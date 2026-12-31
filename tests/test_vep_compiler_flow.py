"""Exercise the opt-in prediction image through the local Hub and FakeModal."""
import pytest
import yaml

from bmb_eval import approval, cli, modal_sync, node
from bmb_eval.client import Client
from test_modal_backend import _modal_node, fm  # noqa: F401
from test_node import EXAMPLE_BUNDLE, _connect, _final_results, _split_task, hub, provider_files  # noqa: F401


@pytest.mark.parametrize("options", [{}, {"vep_compiler_tasks": ["example_vep_v1"]}], ids=["default", "enabled"])
def test_compiler_only_for_vep_prediction(hub, provider_files, tmp_path, fm, monkeypatch, options):
    store, url = hub
    root = _modal_node(tmp_path / "node", **options).parent
    monkeypatch.setattr(cli, "_selftest", lambda *a, **kw: 0)  # requires real isolation
    monkeypatch.setattr(node, "MODAL_VERIFY_PAUSE_S", 0)
    tasks = ("example_vep_v1", "example_vep_v10")  # exact match, not a prefix
    for task in tasks:
        code, _ = store.add_enrollment(_split_task(tmp_path / task, name=task, final_limits="gpus: 1"))
        cfg = _connect(root, url, code, provider_files[0])
    assert not approval.diff(cfg)
    worker = node.Worker(cfg)
    assert worker.accepting()
    agent = Client(url, store.add_agent("example"))
    primary = "im-fake0001"
    for task in tasks:
        start = len(fm.created)
        sid = agent.submit_async(task, EXAMPLE_BUNDLE)["submission_id"]
        worker.drain()
        val = agent.status(sid)["result"]
        assert val["status"] == "ok" and val["split"] == "validation"
        fid = store.request_final(sid)
        worker.drain()
        final = _final_results(store, [fid])[fid]
        assert final["status"] == "ok" and final["split"] == "test"
        image = "im-fake0002" if options and task == tasks[0] else primary
        stages = [(fm.stage_of(r), r["image"]) for r in fm.created[start:] if fm.stage_of(r) != "stage"]
        assert stages == [("predict", image), ("validate", primary), ("score", primary)] * 2

    stagers = [r for r in fm.created if fm.stage_of(r) == "stage"]
    assert stagers and all(r["image"] == primary for r in stagers)
    assert all(r["block_network"] for r in fm.created)


def test_changed_destinations_refused_before_sync(hub, provider_files, tmp_path, fm, monkeypatch):
    store, url = hub
    tid = "example_vep_v1"
    path = _modal_node(tmp_path / "node", vep_compiler_tasks=[tid])
    code, _ = store.add_enrollment(_split_task(tmp_path / "task", name=tid))
    bind = cli._bind_task
    def drift(*args):
        bind(*args)
        raw = yaml.safe_load(path.read_text())
        raw["modal"]["vep_compiler_tasks"] = [tid, "unrelated"]
        cli.save_yaml(path, raw)
    monkeypatch.setattr(cli, "_bind_task", drift)
    monkeypatch.setattr(modal_sync, "sync", lambda *_: pytest.fail("unexpected upload"))
    with pytest.raises(SystemExit, match="profile changed"):
        _connect(path.parent, url, code, provider_files[0])
    assert not fm.created
