"""Startup contract for the dedicated pool entry point; no SDK, VM or data access."""
import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

import pytest

from bmb_eval import approval, cli, confidential, enable_ledger, enable_pool as pool
from bmb_eval import enable_pool_config as policy, enable_shared as e


def plan():
    return dict(generation="a"*32, slots=5, boots=[str(i)*32 for i in range(5)],
                digest="sha256:" + "1"*64, source="e"*40,
                seed_sha256="2"*64, seed_generation="300")


def env(lane):
    return dict({k: v for k, v in e.POINTERS.items() if k != "digest"}, BMB_NODE_ID=e.NODE,
                BMB_ENABLE_POOL=policy.canonical(plan()), BMB_ENABLE_LANE=str(lane),
                BMB_SCORER_GENERATION=plan()["generation"])


@pytest.mark.parametrize("field", sorted(env(0)))
def test_no_partial_enrollment(monkeypatch, field):
    metadata = env(0)
    metadata.pop(field)
    monkeypatch.setattr(confidential, "cmd_confidential_node", lambda _: pytest.fail("legacy"))
    monkeypatch.setattr(confidential, "_no_dump", lambda: pytest.fail("bootstrap"))
    with pytest.raises(ValueError):
        pool._run(metadata)


@pytest.mark.parametrize("lane", ["-1", "5", True, "01", "４", None])
def test_noncanonical_lanes(lane):
    with pytest.raises(ValueError):
        pool._from_env(dict(env(0), BMB_ENABLE_LANE=lane))


@pytest.mark.parametrize("raw", [json.dumps(plan()), policy.canonical(plan()) + "\n",
                                  '{"slots":5,' + policy.canonical(plan())[1:]])
def test_ambiguous_metadata(raw):
    with pytest.raises(ValueError):
        pool._from_env(dict(env(0), BMB_ENABLE_POOL=raw))


def test_only_zero_enrollment_can_use_image_check(monkeypatch):
    outcomes = []
    monkeypatch.setattr(confidential, "cmd_confidential_node", outcomes.append)
    pool._run({})
    assert outcomes == [None]


def test_redact_startup_failures(monkeypatch, capsys):
    def broken(_):
        raise RuntimeError("sensitive marker")
    monkeypatch.setattr(pool, "_run", broken)
    monkeypatch.setattr(confidential, "STATUS", {})
    assert pool.main() == 2
    out, err = capsys.readouterr()
    assert "refused" in out and "sensitive marker" not in out and not err


@pytest.fixture
def boot(monkeypatch, tmp_path):
    events = []
    p = SimpleNamespace(events=events, memory=True, gpu=True, selftest=0, missing=0)
    monkeypatch.setattr(pool, "Path", lambda x: tmp_path/"worker")
    monkeypatch.setattr(pool, "os", SimpleNamespace(chmod=lambda *a: events.append("traverse")))
    monkeypatch.setattr(confidential, "IDLE_EXIT_S", 1200)
    monkeypatch.setattr(confidential, "_no_dump", lambda: events.append("safe"))
    monkeypatch.setattr(confidential, "_is_tmpfs", lambda path: p.memory)
    monkeypatch.setattr(confidential, "_traversable", lambda _: None)
    monkeypatch.setattr(confidential, "_attested_credentials", lambda _: events.append("attest"))
    monkeypatch.setattr(approval, "seed_hashes", lambda h: events.append("hashes"))
    monkeypatch.setattr(approval, "approve", lambda _: events.append("approve"))
    monkeypatch.setattr(cli, "_selftest", lambda *a, **k: p.selftest)
    monkeypatch.setattr(e, "validation_gpu_key", lambda cfg: "gpu" if p.gpu else None)
    monkeypatch.setattr(pool, "time", SimpleNamespace(
        monotonic=lambda: events.count("sleep")*5, sleep=lambda _: events.append("sleep")))

    def lookup(path, **kw):
        assert path in (enable_ledger.BOOTSTRAP, enable_ledger.STATE, enable_ledger.FENCE)
        if p.missing:
            p.missing -= 1
            return None
        return True

    bucket = SimpleNamespace(get_blob=lookup)
    google = ModuleType("google")
    cloud = ModuleType("google.cloud")
    google.cloud = cloud
    cloud.storage = SimpleNamespace(Client=lambda **kw: SimpleNamespace(bucket=lambda name: bucket))
    cloud.kms = SimpleNamespace(KeyManagementServiceClient=lambda **kw: None)
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)

    def permit(b, c):
        assert b is bucket and c == plan()
        events.append("permission")
        return SimpleNamespace(verify=lambda: events.append("validated") or True)

    def open_task(root, permit, kms, lane):
        assert isinstance(root, Path)
        events.append(("read", lane))
        return SimpleNamespace(hub={"url": "https://eval.invalid", "secret": "fake"},
                               validation_gpu_checked="gpu", state_dir=root/"state",
                               tasks={e.TASK: SimpleNamespace(contract="v7")}), {}, None

    def ledger(sealed, config, lane, boot):
        assert config == plan() and boot == plan()["boots"][lane] and sealed.bucket is bucket
        events.append(("book", lane))
        return SimpleNamespace(initialize=lambda: events.append("initialize"),
                               bind_contract=lambda v: events.append(("contract", v)))

    monkeypatch.setattr(pool, "Permit", permit)
    monkeypatch.setattr(pool, "_open_task", open_task)
    monkeypatch.setattr(enable_ledger, "Ledger", ledger)
    monkeypatch.setattr(pool, "PoolWorker", lambda cfg, api, **kw: SimpleNamespace(
        accepting=lambda: True, _validation_gpu_ready=lambda: True, api=api))
    monkeypatch.setattr(pool, "_serve", lambda worker, *a: events.append(("serve", worker.api.lane)))
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    return p


@pytest.mark.parametrize("lane", range(5))
def test_boot_authority_order(boot, lane):
    boot.missing = 2
    pool._run(env(lane))
    events = boot.events
    assert events[:7] == ["safe", "traverse", "attest", "permission", ("read", lane), "hashes", "approve"]
    assert events[7:10] == [("book", lane), ("contract", "v7"), "validated"]
    assert events[-1] == ("serve", lane)
    assert events.count("initialize") == (1 if not lane else 0)
    assert events.count("sleep") == (2 if lane else 0)


@pytest.mark.parametrize("failure", ["memory", "selftest", "gpu", "missing"])
def test_no_service_on_unconfirmed_boot(boot, failure):
    setattr(boot, failure, {"memory": False, "selftest": 1, "gpu": False, "missing": 999}[failure])
    with pytest.raises(ValueError):
        pool._run(env(2))
    assert "initialize" not in boot.events and ("serve", 2) not in boot.events
    if failure == "memory":
        assert "attest" not in boot.events
    if failure in ("selftest", "gpu"):
        assert ("book", 2) not in boot.events
