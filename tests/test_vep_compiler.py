"""Offline controls for the optional second Modal prediction image."""
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from bmb_eval import approval, cli, handoff, modal_backend as mb, modal_sync, node
from bmb_eval.config import Config, ModalSettings, TaskBinding
from bmb_eval.runner import Runner
from bmb_eval.sandbox import Mount, SandboxRefused
from bmb_eval.store import Store
from fake_modal import FakeImage
from test_modal_backend import _modal_node, fm  # noqa: F401

TASK_IDS = ["example_vep_v1", "example_a", "example_b"]


@pytest.fixture
def pair(tmp_path, fm):
    cfg = Config.load(_modal_node(tmp_path / "node", vep_compiler_tasks=TASK_IDS))
    approval.approve(cfg, reviewed=approval.fingerprint(cfg))
    return cfg, mb.modal_dir(cfg) / "image.json"


@pytest.mark.parametrize("value", [1, False, True, "all", None, [None], ["*"], ["example_*"],
                                   ["example", "example"], ["example "], ["a", "b", "c", "d"]])
def test_opt_in_is_a_bounded_list_of_exact_ids(value):
    with pytest.raises(SystemExit):
        ModalSettings.parse({"vep_compiler_tasks": value}, "node")


def test_exact_modal_tasks_only(pair):
    cfg, _ = pair
    assert cfg.compiler_tasks == set(TASK_IDS)
    assert not ({"example_vep_v10", "VEP", "example_a ", "other"} & cfg.compiler_tasks)
    assert set(approval.fingerprint(cfg)["sandbox"]["modal"]["vep_compiler"]["tasks"]) == cfg.compiler_tasks
    cfg.backend = "bwrap"
    assert not cfg.compiler_tasks


@pytest.mark.parametrize("key,value", [
    ("vep_image_id", None), ("vep_image_id", 3), ("vep_image_id", "im-fake0001"),
    ("vep_image_id", "im-wrong\n"), ("app", "other"), ("environment", "other"), ("stamp", "wrong"),
])
def test_incomplete_pair_rejected_before_sync_or_approval(pair, key, value, monkeypatch):
    cfg, path = pair
    before = approval.lock_path(cfg).read_bytes()
    path.write_text(json.dumps({**mb.image_record(cfg), key: value}))
    monkeypatch.setattr(modal_sync, "unsynced", lambda *_: pytest.fail("checked uploads"))
    assert mb.stale_message(cfg)
    with pytest.raises(SystemExit):
        cli.cmd_approve(SimpleNamespace(config=cfg.path))
    with pytest.raises(SystemExit):
        approval.approve(cfg)
    assert approval.lock_path(cfg).read_bytes() == before


def test_second_build_fails_without_publishing_half_a_pair(pair, monkeypatch):
    cfg, path = pair
    before = path.read_bytes()
    def fail(self, *commands):
        assert self.object_id == "im-fake0001"
        assert "install -y --no-install-recommends g++" in commands[0]
        assert "Python.h" in commands[1]
        raise RuntimeError("second build failed")
    monkeypatch.setattr(FakeImage, "run_commands", fail)
    with pytest.raises(RuntimeError, match="second build failed"):
        mb.deploy(cfg)
    assert path.read_bytes() == before


def test_unapproved_pair_is_not_used_or_approved_during_review(pair, monkeypatch):
    cfg, path = pair
    old = approval.lock_path(cfg).read_bytes()
    replacement = {**mb.image_record(cfg), "vep_image_id": "im-different"}
    def rotate(_cfg):
        path.write_text(json.dumps(replacement))
        return []
    monkeypatch.setattr(modal_sync, "unsynced", rotate)
    with pytest.raises(SystemExit, match="review again"):
        cli.cmd_approve(SimpleNamespace(config=cfg.path))
    assert approval.lock_path(cfg).read_bytes() == old
    assert approval.blocks(cfg)[0]
    with pytest.raises(SandboxRefused):
        mb.ModalSandbox(cfg).image(vep=True)
    with pytest.raises(SystemExit, match="approved"):
        cli.cmd_eval(SimpleNamespace(config=cfg.path, task=TASK_IDS[0]))


def test_approved_snapshot_survives_record_change_during_pin(pair, monkeypatch):
    cfg, path = pair
    worker = node.Worker(cfg, api=Mock())
    monkeypatch.setattr(worker, "_modal_drift", lambda: {})
    pin = worker.runner.sandbox.pin_image
    def rotate(rec):
        path.write_text(json.dumps({**rec, "vep_image_id": "im-next", "image_id": "im-newbase"}))
        pin(rec)
    monkeypatch.setattr(worker.runner.sandbox, "pin_image", rotate)
    assert worker._gates() == (None, {})
    assert worker.runner.sandbox.image().object_id == "im-fake0001"
    assert worker.runner.sandbox.image(vep=True).object_id == "im-fake0002"
    assert node.Worker(cfg, api=Mock())._gates()[0]


def test_recovery_claim_filters_in_the_transaction(tmp_path):
    store = Store(tmp_path)
    store.add("a", "blocked", "example", 0)
    store.add("b", "ready", "example", 0)
    assert store.next_queued(tasks=[]) is None
    assert store.next_queued("worker", tasks=["ready"])[0] == "b"
    assert store.next_queued(tasks=["ready"]) is None
    assert store.next_queued("other", tasks=["blocked"])[0] == "a"
    assert store.count_total("example", "blocked") == 1


def test_review_requires_idle_even_for_worker_with_no_recent_status(pair):
    cfg, _ = pair
    before = approval.lock_path(cfg).read_bytes()
    instance = handoff.Instance(cfg.state_dir, "draining")
    try:
        with pytest.raises(SystemExit, match="drain"):
            cli.cmd_approve(SimpleNamespace(config=cfg.path))
    finally:
        instance.close()
    assert approval.lock_path(cfg).read_bytes() == before


def test_no_bootstrapping_other_tasks_without_a_prior_lock(pair, monkeypatch):
    cfg, _ = pair
    approval.lock_path(cfg).unlink()
    with pytest.raises(SystemExit, match="explicitly"):
        approval.approve(cfg)
    monkeypatch.setattr(approval, "_task_parts", lambda cfg: {"old": {"a": 1}, "new": {"b": 2}})
    with pytest.raises(SystemExit, match="separately"):
        approval.approve(cfg, reviewed=approval.fingerprint(cfg), enrolling="new")
    assert not approval.lock_path(cfg).exists()


@pytest.mark.parametrize("when", ["before", "during"])
def test_image_approval_never_absorbs_an_unrelated_task(pair, monkeypatch, when):
    cfg, _ = pair
    before = approval.lock_path(cfg).read_bytes()
    def change():
        monkeypatch.setattr(approval, "_task_parts", lambda cfg: {"control": {"inputs": "changed"}})
    if when == "before":
        change()
    else:
        def rotate(cfg):
            change()
            return []
        monkeypatch.setattr(modal_sync, "unsynced", rotate)
    with pytest.raises(SystemExit, match="review"):
        cli.cmd_approve(SimpleNamespace(config=cfg.path))
    assert approval.lock_path(cfg).read_bytes() == before


@pytest.mark.parametrize("tid", TASK_IDS)
def test_predict_checks_actual_split_volume_and_links(pair, monkeypatch, tmp_path, tid):
    cfg, _ = pair
    val, test = tmp_path / "val", tmp_path / "test"
    cfg.tasks[tid] = TaskBinding(tid, tmp_path / "task", val / "samples.parquet",
                                 tmp_path / "answers", Mock(), inputs_dir=val, test_inputs_dir=test)
    _, entries, _ = modal_sync.plan(cfg)
    # A co-hosted task may have the same resolved input path.
    mounts = [{**entries[0], "task": "control", "volume": "another"}, *entries]
    monkeypatch.setattr(mb, "load_mounts", lambda cfg: mounts)
    sb = mb.ModalSandbox(cfg)
    bundle = Mount("BMB_BUNDLE", cfg.state_dir / "runs" / "b", "/bundle")
    for split, folder in (("validation", val), ("test", test)):
        inputs = Mount("BMB_INPUTS_DIR", folder, mb.INPUTS)
        def plan():
            return sb.plan("predict", [bundle, inputs], predict_for=(tid, split))
        assert plan().task == tid
        e = next(e for e in entries if e["kind"] == f"inputs_{split}")
        other = next(o for o in entries if o is not e and o["kind"] in mb.INPUT_KINDS)
        for key, value in (("volume", other["volume"]), ("host", other["host"]),
                           ("links", {"hidden": "a" * 64}), ("kind", other["kind"]), ("path", "subdir")):
            old = e[key]
            e[key] = value
            with pytest.raises(SandboxRefused):
                plan()
            e[key] = old
        with pytest.raises(SandboxRefused):
            sb.plan("predict", [bundle, inputs])
    cfg.batch_families = True
    assert Runner(cfg).predict_batch([("1", "control"), ("2", tid)], tmp_path) == {}
    monkeypatch.setattr(mb, "load_mounts", lambda cfg: entries)
    with pytest.raises(PermissionError, match="separately"):
        sb.plan("predict", [bundle, Mount("BMB_INPUTS_DIR_0", val, mb.INPUTS + "/0")], batched=True)


@pytest.mark.parametrize("condition", ["unapproved", "unpinned", "paused", "blocked", "ready"])
def test_recovery_checks_before_taking_ownership(pair, monkeypatch, condition):
    cfg, _ = pair
    tid = TASK_IDS[0]
    worker = node.Worker(cfg, api=Mock())
    worker.api.hello.return_value = {}
    worker.api.next.return_value = None
    worker.store.add("job", tid, "agent", 0)
    worker._running_as = None if condition == "unpinned" else approval.node_fingerprint(cfg)
    if condition == "paused":
        node.paused_path(cfg).touch()
    monkeypatch.setattr(worker, "accepting", lambda: condition != "unapproved")
    monkeypatch.setattr(worker, "_open_tasks", lambda: [] if condition == "blocked" else [tid])
    monkeypatch.setattr(worker, "_room_for_any", lambda: True)
    monkeypatch.setattr(worker, "_need", Mock(return_value=(1, 1, 0)))
    monkeypatch.setattr(worker, "_dispatch", Mock())
    worker.step()
    if condition == "ready":
        assert worker._dispatch.call_args.args[:3] == ("job", tid, "agent")
        assert worker.store.next_queued() is None
    else:
        worker._dispatch.assert_not_called()
        assert worker.store.next_queued() == ("job", tid, "agent")
