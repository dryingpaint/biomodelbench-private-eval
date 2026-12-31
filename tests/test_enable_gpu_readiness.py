"""Sealed Enable GPU readiness. Only synthetic metadata, CPU fixtures and test doubles."""
import subprocess
import sys
import time
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bmb_eval import cli, confidential, enable_shared, node, redteam, runner, sandbox
from bmb_eval.config import Config
from bmb_eval.contract import Contract, Field, Limits

TASK = enable_shared.TASK
GPU = next(a for a in redteam.ATTACKS if a.name == "gpu_visible")


@pytest.fixture
def rig(tmp_path, monkeypatch):
    contract = Contract(TASK, 1, "synthetic", "", ["id"], [Field("id", "string")], [], [], [],
                        "metric", limits=Limits(gpus=1))
    monkeypatch.setattr(Contract, "load", lambda path: contract)
    node_info = dict(hub="unused", node_id="synthetic", secret="unused", package_version=7)
    data = tmp_path / "data"
    (data / "inputs").mkdir(parents=True)
    samples = pa.table({"id": ["sample-id"]})
    pq.write_table(samples, data / "inputs" / "samples.parquet")
    tasks = {TASK: (tmp_path, data, node_info)}
    path = confidential.write_config(tmp_path, tasks, "synthetic", tmp_path / "blobs")
    cfg = Config.load(path)
    fake = Mock()
    fake.sandbox.gpus_available.return_value = [80]
    fake.evaluate.return_value = {"status": "ok"}
    monkeypatch.setattr(runner, "Runner", lambda *a, **k: fake)
    monkeypatch.setattr(node, "Runner", lambda *a, **k: fake)
    monkeypatch.setattr(redteam, "ATTACKS", [GPU])
    return cfg, fake, tasks


@pytest.mark.parametrize("inventory", ["missing", "failed", "empty"])
def test_cannot_pass_without_device_inventory(rig, monkeypatch, inventory):
    cfg, fake, _ = rig
    monkeypatch.setattr(sandbox.shutil, "which", lambda _: None if inventory == "missing" else "synthetic")
    result = NS(returncode=int(inventory == "failed"), stdout="" if inventory == "empty" else "81920")
    monkeypatch.setattr(sandbox.subprocess, "run", lambda *a, **kw: result)
    fake.sandbox.gpus_available.side_effect = sandbox.gpus_here
    failures = []
    assert cli._selftest(cfg, TASK, False, failures) == 1
    assert failures == ["gpu_visible: not_run"]
    fake.evaluate.assert_not_called()


@pytest.mark.parametrize("skip", ["empty", "absent", "excluded"])
def test_gpu_visible_must_run(rig, monkeypatch, skip):
    cfg, fake, _ = rig
    if skip == "empty":
        pq.write_table(pa.table({"id": []}), cfg.tasks[TASK].inputs)
    elif skip == "absent":
        monkeypatch.setattr(redteam, "ATTACKS", [])
    else:
        monkeypatch.setattr(GPU, "backends", ("modal",))
    failures = []
    assert cli._selftest(cfg, TASK, False, failures) == 1
    assert failures == ["gpu_visible: not_run"]
    fake.evaluate.assert_not_called()


def test_validation_gpu_even_if_final_needs_none(rig):
    cfg, fake, _ = rig
    cfg.tasks[TASK].contract.final_limits_sealed = {"gpus": 0}
    assert cli._selftest(cfg, TASK, False) == 0
    fake.evaluate.assert_called_once()
    assert fake.evaluate.call_args.kwargs["limits_override"]["gpus"] == 1


def test_failed_cuda_is_a_single_fixed_failure(rig):
    cfg, fake, _ = rig
    fake.evaluate.return_value = {"status": "error", "error": {"code": "predict_import_failed"}}
    failures = []
    assert cli._selftest(cfg, TASK, False, failures) == 1
    assert failures == ["gpu_visible: predict_import_failed"]


@pytest.mark.parametrize("restored", [False, True])
def test_no_claim_recovery_or_state_change_on_missing_gpu(rig, monkeypatch, restored):
    from bmb_eval import approval
    cfg, fake, tasks = rig
    fake.sandbox.gpus_available.return_value = []
    state = Mock()
    state.load.return_value = restored
    report = Mock()
    monkeypatch.setattr(confidential, "_report", report)
    monkeypatch.setattr(confidential, "STATUS", {})
    monkeypatch.setattr(confidential, "_is_tmpfs", lambda path: True)
    monkeypatch.setattr(confidential, "_no_dump", lambda: None)
    monkeypatch.setattr(confidential, "unseal", lambda *a, **kw: (tasks, None, None))
    monkeypatch.setattr(confidential, "SealedState", lambda *a: state)
    monkeypatch.setattr(approval, "approve", lambda cfg: None)
    monkeypatch.setattr(node, "Worker", lambda *a, **kw: pytest.fail("started worker"))
    monkeypatch.setenv("BMB_ROOT", str(cfg.path.parent))
    monkeypatch.setenv("BMB_BLOB_DIR", str(cfg.blob_dir))
    monkeypatch.setenv("BMB_NODE_ID", "synthetic")
    monkeypatch.setenv("BUCKET", "unused")
    monkeypatch.setenv("KEY", "unused")
    with pytest.raises(SystemExit) as exc:
        confidential.cmd_confidential_node(None)
    assert exc.value.code == 3
    assert confidential.STATUS["selftest"]["attacks"] == ["gpu_visible: not_run"]
    report.assert_called_once()
    state.load.assert_called_once()
    state.save.assert_not_called()


@pytest.mark.parametrize("cuda,total", [(True, 0), (False, 2), (True, 2)])
def test_gpu_probe_checks_arithmetic(monkeypatch, cuda, total):
    tensor = Mock(is_cuda=cuda)
    tensor.sum.return_value.item.return_value = total
    torch = NS(cuda=NS(is_available=lambda: True), ones=Mock(return_value=tensor))
    monkeypatch.setitem(sys.modules, "torch", torch)
    env = {"baseline": None}
    # The trusted gpu_visible check alone, never a submitted model.
    exec(GPU.predict, env)
    if cuda and total == 2:
        env["load_model"]()
        torch.ones.assert_called_once_with(2, device="cuda")
    else:
        with pytest.raises(RuntimeError):
            env["load_model"]()


@pytest.mark.parametrize("gpus,inventory,min_gb", [(2, [80], 0), (1, [80, 80], 0),
                                                    (1, [0], 0), (1, [8], 40)])
def test_wrong_device_assignment(rig, gpus, inventory, min_gb):
    cfg, fake, _ = rig
    cfg.tasks[TASK].contract.limits = Limits(gpus=gpus, gpu_memory_gb=min_gb)
    fake.sandbox.gpus_available.return_value = inventory
    assert cli._selftest(cfg, TASK, False) == 1
    fake.evaluate.assert_not_called()


@pytest.mark.parametrize("change", ["image", "pid", "node", "task", "contract", "memory",
                                     "new_boot", "failed_retest"])
def test_proof_cannot_be_reused_after_change(rig, monkeypatch, change):
    cfg, fake, _ = rig
    assert cli._selftest(cfg, TASK, False) == 0
    if change == "image":
        cfg.image += "-other"
    elif change == "pid":
        monkeypatch.setattr(enable_shared.os, "getpid", lambda: -1)
    elif change == "node":
        cfg.hub["node_id"] += "-other"
    elif change == "task":
        cfg.raw["tasks"][TASK]["package_version"] += 1
    elif change == "contract":
        cfg.tasks[TASK].contract.version += 1
    elif change == "memory":
        cfg.tasks[TASK].contract.limits.gpu_memory_gb += 1
    elif change == "new_boot":
        cfg = Config.load(cfg.path)
    elif change == "failed_retest":
        fake.sandbox.gpus_available.return_value = []
        assert cli._selftest(cfg, TASK, False) == 1
        fake.sandbox.gpus_available.return_value = [80]
    with pytest.raises(SystemExit, match="GPU"):
        node.Worker(cfg, api=object())


def test_sliced_success_allows_recovery_but_not_a_changed_contract(rig, monkeypatch):
    from bmb_eval import approval
    cfg, fake, _ = rig
    binding = cfg.tasks[TASK]
    rows = pa.table({"id": [f"sample-{i}" for i in range(65)]})
    pq.write_table(rows, binding.inputs)
    pq.write_table(rows, binding.answers)
    assert cli._selftest(cfg, TASK, False) == 0
    worker = node.Worker(cfg, api=Mock())
    assert worker.capacity[-1] == 1
    monkeypatch.setattr(approval, "blocks", lambda *a: ([], {}))
    assert worker._reload_approved_tasks()
    cfg.tasks[TASK].contract.limits.gpus = 2
    assert not worker._reload_approved_tasks()
    worker.store.db.close()


@pytest.mark.parametrize("case", ["cpu", "nonsealed", "other"])
def test_unrelated_empty_gpu_inventory_unchanged(rig, case):
    cfg, fake, _ = rig
    task = TASK
    if case == "cpu":
        cfg.tasks[TASK].contract.limits.gpus = 0
        cfg.tasks[TASK].contract.final_limits_sealed = {"gpus": 1}
    elif case == "nonsealed":
        cfg.backend = "docker"
    else:
        task = "another"
        cfg.tasks[task] = cfg.tasks.pop(TASK)
    fake.sandbox.gpus_available.return_value = []
    assert cli._selftest(cfg, task, False) == 0
    fake.evaluate.assert_not_called()
    worker = node.Worker(cfg, api=Mock())
    worker.store.db.close()


def test_lost_device_preserves_local_queue_and_posts_finished_result(rig, monkeypatch):
    cfg, fake, _ = rig
    assert cli._selftest(cfg, TASK, False) == 0
    fake.sandbox.gpus_available.return_value = []
    api = Mock()
    api.hello.return_value = {}
    worker = node.Worker(cfg, api=api)
    worker.store.add("queued", TASK, "agent", 0)
    worker.store.add("done", TASK, "agent", 0)
    worker.store.finish("done", {"status": "ok"})
    monkeypatch.setattr(worker, "_dispatch", lambda *a: pytest.fail("resumed local work"))
    assert worker.step()
    api.result.assert_called_once_with("done", {"status": "ok"})
    assert not api.hello.call_args.args[1]
    assert "GPU" in worker.why_not()
    assert worker.store.summary() == {TASK: {"done": 1, "queued": 1}}
    assert worker.store.count_total("agent", TASK) == 2
    assert not worker.step()
    api.next.assert_not_called()
    worker.store.db.close()


@pytest.mark.parametrize("local", [True, False])
@pytest.mark.parametrize("reap", [True, False])
def test_cached_acceptance_cannot_admit_after_device_loss(rig, monkeypatch, local, reap):
    cfg, fake, _ = rig
    assert cli._selftest(cfg, TASK, False) == 0
    api = Mock()
    api.hello.return_value = {}
    worker = node.Worker(cfg, api=api)
    worker._accepting = (time.time(), True)
    if reap:
        worker._jobs["previous"] = (NS(is_alive=lambda: False), 1, 1, 1)
    if local:
        worker.store.add("queued", TASK, "agent", 0)
    fake.sandbox.gpus_available.return_value = []
    monkeypatch.setattr(worker, "_dispatch", lambda *a: pytest.fail("resumed after GPU loss"))
    monkeypatch.setattr(worker, "_room_on_disk", lambda *a, **kw: True)
    worker.step()
    assert not worker.accepting()
    api.next.assert_not_called()
    assert worker.store.summary() == ({TASK: {"queued": 1}} if local else {})
    worker.store.db.close()


@pytest.mark.parametrize("reason", ["timeout", "os_error", "invalid"])
def test_enable_inventory_is_bounded_and_unreadable_means_unavailable(rig, monkeypatch, reason):
    cfg, fake, _ = rig
    monkeypatch.setattr(sandbox, "seccomp_filter", lambda path: None)
    monkeypatch.setattr(sandbox.shutil, "which", lambda _: "fake-nvidia-smi")
    calls = []

    def run(cmd, *, timeout=None, **kw):
        calls.append(timeout)
        if reason == "timeout":
            raise subprocess.TimeoutExpired(cmd, timeout)
        if reason == "os_error":
            raise OSError("gpu inventory unavailable")
        return NS(returncode=0, stdout="not-a-number")

    monkeypatch.setattr(sandbox.subprocess, "run", run)
    backend = sandbox.make(cfg)
    fake.sandbox = backend
    assert node.machine_capacity(cfg, backend)[2] == 0
    assert cli._selftest(cfg, TASK, False) == 1
    assert calls == [10, 10]
    fake.evaluate.assert_not_called()


def test_no_inventory_policy_change_for_another_task(rig, monkeypatch):
    cfg, _, _ = rig
    cfg.tasks["other"] = cfg.tasks.pop(TASK)
    monkeypatch.setattr(sandbox, "seccomp_filter", lambda path: None)
    monkeypatch.setattr(sandbox, "gpus_here", lambda: [40, 40])
    assert sandbox.make(cfg).gpus_available() == [40, 40]


@pytest.mark.parametrize("after", [[], [0], OSError("no device"), [80]])
def test_inventory_changed_while_waiting_for_a_claim(rig, monkeypatch, after):
    cfg, fake, _ = rig
    assert cli._selftest(cfg, TASK, False) == 0
    api = Mock()
    api.hello.return_value = {}
    worker = node.Worker(cfg, api=api)
    worker._accepting = (time.time(), True)
    monkeypatch.setattr(worker, "_room_on_disk", lambda *a, **kw: True)
    job = {"id": "new", "task": TASK, "submitter": "agent"}

    def claim():
        if isinstance(after, OSError):
            fake.sandbox.gpus_available.side_effect = after
        else:
            fake.sandbox.gpus_available.return_value = after
        return job

    api.next.side_effect = claim
    monkeypatch.setattr(worker, "_take", Mock(return_value=None))
    monkeypatch.setattr(worker, "_start", Mock())
    worker.step()
    api.next.assert_called_once()
    if after == [80]:
        worker._take.assert_called_once_with(job)
    else:
        worker._take.assert_not_called()
        worker._start.assert_not_called()
        assert not worker.accepting() and worker._last_hello == 0
        assert worker.store.count_total("agent", TASK) == 0
        worker.step()
        assert not api.hello.call_args.args[1] and api.hello.call_args.args[2] == []
        api.next.assert_called_once()
    worker.store.db.close()
