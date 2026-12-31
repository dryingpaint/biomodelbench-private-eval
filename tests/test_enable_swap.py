"""Exercise the actual administrator flow. The provider and clock are entirely fake."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest

import test_enable_partner as partner
from test_enable_partner import evidence, observer, offline, record  # noqa: F401

spec = importlib.util.spec_from_file_location("swap", partner.SCRIPT.with_name("swap.py"))
swap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(swap)
KIT = partner.kit
URI = "gs://" + KIT.BUCKET + "/" + KIT.OBJECT
CREATED = ("Created: " + URI + "#" + partner.GEN + "\n").encode()
PROVIDER = KIT.POOL + "/providers/attestation"
OP = PROVIDER + "/operations/fake-1"
SUCCESS = {"name": OP, "done": True, "response": {"name": PROVIDER}}
CLI = "/test-only/bin/gcloud"


@pytest.fixture(autouse=True)
def fixture_pins(monkeypatch):
    actual = dict(partner.PLAN, source=swap.SOURCE, digest=swap.DIGEST)
    monkeypatch.setattr(partner, "PLAN", actual)
    monkeypatch.setattr(partner, "MANIFEST", KIT.canonical(actual))


@pytest.fixture
def owner(observer, record, monkeypatch, tmp_path):  # noqa: F811
    obs, prompts, calls, changes = observer
    _, live = record
    f = SimpleNamespace(obs=obs, prompts=[prompts[2], prompts[4], "SWAP"],
                        config={"core": {"account": "owner@example.org"}},
                        updates=[], outputs=[], reads=[], calls=calls, changes=changes,
                        mutation=lambda _: None, created=CREATED, first=SUCCESS, later=SUCCESS,
                        cloud=live, elapsed=0.0)
    # CI checks evidence structure with a stub. The real verifier refuses the
    # stub, so only substitute the known test digest inside this fixture.
    monkeypatch.setattr(swap, "PROOF", partner.sha(Path("provenance.json").read_bytes()))
    monkeypatch.setattr(swap, "__file__", str(tmp_path / "swap.py"))
    monkeypatch.setattr(swap, "owner_cli", lambda: CLI)
    monkeypatch.setattr(swap, "time", SimpleNamespace(
        time=lambda: partner.NOW + f.elapsed, monotonic=lambda: f.elapsed,
        sleep=lambda delay: setattr(f, "elapsed", f.elapsed + delay)))
    monkeypatch.setattr("builtins.input", lambda _: f.prompts.pop(0))
    mock_reads = subprocess.run

    def simulate(argv, **kwargs):
        assert argv[0] == CLI and "--quiet" in argv
        assert kwargs.get("stdin") == subprocess.DEVNULL
        assert "shell" not in kwargs and 0 < kwargs["timeout"] <= 60
        if argv[1:3] == ["config", "list"]:
            f.mutation("account")
            return subprocess.CompletedProcess(argv, 0, json.dumps(f.config).encode(), b"")
        assert "--project=" + KIT.PROJECT in argv
        assert "--account=owner@example.org" in argv
        if argv[1:3] == ["storage", "cp"]:
            assert argv[4] == URI and "--if-generation-match=0" in argv
            assert "--custom-metadata=v7-generation=110,wrapped-generation=120" in argv
            assert Path(argv[3]).read_bytes() == partner.MANIFEST
            assert Path(argv[3]).resolve() != Path(KIT.FILE).resolve()
            f.updates.append("create")
            partner.uploaded(live)
            f.mutation("create")
            return subprocess.CompletedProcess(argv, 0, b"", b"Copying geometry...\r" + f.created)
        if argv[1:3] == ["storage", "cat"]:
            assert argv[3] == URI + "#" + partner.GEN
            f.reads.append(argv[3])
            f.mutation("read")
            data = f.outputs.pop(0) if f.outputs else partner.MANIFEST
            return subprocess.CompletedProcess(argv, 0, data, b"")
        if "update-oidc" in argv:
            assert argv[1:6] == ["iam", "workload-identity-pools", "providers",
                                 "update-oidc", "attestation"]
            assert "--attribute-condition=" + KIT.condition(swap.DIGEST) in argv
            assert "--workload-identity-pool=" + KIT.RING in argv
            assert "--location=global" in argv and len(argv) == 14
            f.updates.append("update")
            live["providers"][0]["attributeCondition"] = KIT.condition(swap.DIGEST)
            f.mutation("update")
            return subprocess.CompletedProcess(argv, 0, json.dumps(f.first).encode(), b"")
        if "operations" in argv:
            assert argv[4:7] == ["operations", "describe", "fake-1"]
            assert "--provider=attestation" in argv
            f.mutation("poll")
            return subprocess.CompletedProcess(argv, 0, json.dumps(f.later).encode(), b"")
        result = mock_reads(["gcloud", *argv[1:]], **kwargs)
        f.mutation("metadata")
        return result

    monkeypatch.setattr(subprocess, "run", simulate)
    monkeypatch.setattr(obs.kit, "time", swap.time)
    monkeypatch.setattr(obs, "time", swap.time)
    f.guard = lambda: None  # A simulated current operator lease only.
    f.go = lambda: swap.switch(obs, guard=f.guard, confirm=lambda: input("") == "SWAP")
    return f


def refuse(owner, changes):
    with pytest.raises((ValueError, OSError, subprocess.SubprocessError)):
        owner.go()
    assert not Path(swap.DONE).exists()
    assert owner.updates == changes


@pytest.mark.parametrize("pending", [False, True])
def test_real_owner_flow_on_fictional_evidence(owner, pending):
    if pending:
        owner.first = {"name": OP}
    owner.go()
    assert owner.updates == ["create", "update"] and len(owner.reads) == 2
    raw = Path(swap.DONE).read_bytes()
    assert raw == KIT.canonical(dict(
        schema="enable-owner-swap/v1", generation=partner.PLAN["generation"],
        hub_fingerprint="8"*64, manifest_sha256=KIT.sha(partner.MANIFEST),
        image_digest=swap.DIGEST, review_sha256=KIT.sha(Path("review.json").read_bytes()),
        object_generation=partner.GEN, verified_at=int(partner.NOW + owner.elapsed),
    ))
    for filename in (swap.STARTED, swap.CREATED, swap.DONE):
        assert Path(filename).stat().st_mode & 0o777 == 0o600
    with pytest.raises(ValueError):
        owner.go()
    assert owner.updates == ["create", "update"]


@pytest.mark.parametrize("index", [0, 1, 2])
def test_independent_values_and_consent_required(owner, index):
    owner.prompts[index] = "wrong"
    refuse(owner, [])
    assert not owner.calls


@pytest.mark.parametrize("extra", [
    {"auth": {"impersonate_service_account": "other"}},
    {"core": {"account": "other@project.iam.gserviceaccount.com"}},
    {"core": {"account": "one\nspoof@example.org"}},
    {"auth": {"disable_ssl_validation": True}},
    {"api_endpoint_overrides": {"storage": "other"}},
])
def test_refuses_cli_overrides(owner, extra):
    owner.config.update(extra)
    refuse(owner, [])
    assert not owner.calls


@pytest.mark.parametrize("bad", [b"", b"Created: gs://wrong#1", CREATED*2, CREATED + b"Created:",
                                   CREATED.replace(partner.GEN.encode(), b"0")])
def test_no_inferred_create(owner, bad):
    owner.created = bad
    refuse(owner, ["create"])
    assert Path(swap.STARTED).exists() and not Path(swap.CREATED).exists()
    refuse(owner, ["create"])


@pytest.mark.parametrize("bad", [None, b"", b"different", b"\n"])
@pytest.mark.parametrize("last", [False, True])
def test_ambiguous_readback(owner, bad, last):
    owner.outputs = ([partner.MANIFEST] if last else []) + [bad]
    refuse(owner, ["create"] + ["update"] * last)


@pytest.mark.parametrize("bad", [
    {}, {"name": OP}, dict(SUCCESS, name=OP + "/2"), dict(SUCCESS, name=OP + "2"),
    dict(SUCCESS, done=1), dict(SUCCESS, done=False), dict(SUCCESS, error={"code": 14}),
    dict(SUCCESS, response={}), dict(SUCCESS, response={"name": PROVIDER + "-other"}),
])
def test_operation_uncertainty(owner, bad):
    owner.first = {"name": OP, "done": False}
    owner.later = bad
    refuse(owner, ["create", "update"])
    refuse(owner, ["create", "update"])


@pytest.mark.parametrize("phase", ["create", "read", "update", "poll"])
def test_ambiguous_response_never_replayed(owner, phase):
    def lost(p):
        if p == phase:
            raise subprocess.TimeoutExpired("not-for-output", 60)
    owner.first = {"name": OP}
    owner.mutation = lost
    expected = ["create"] + ["update"] * (phase in ("update", "poll"))
    refuse(owner, expected)
    refuse(owner, expected)


@pytest.mark.parametrize("change", ["clock", "approvals", "user", "permissions", "markers"])
def test_drift_after_storage_write(owner, change):
    def drift(phase):
        if phase == "create":
            if change == "clock":
                owner.elapsed += 300
            if change == "approvals":
                Path("readiness.json").write_bytes(b"{}")
            if change == "user":
                owner.config["core"]["account"] = "different@example.org"
            if change == "permissions":
                os.chmod(".", 0o755)
            if change == "markers":
                Path(swap.STARTED).write_bytes(b"{}")
    owner.mutation = drift
    refuse(owner, ["create"])


def test_approval_lost_at_last_provider_check(owner):
    count = 0

    def drift(phase):
        nonlocal count
        if phase == "metadata" and owner.calls[-1][3:5] == ["providers", "list"]:
            count += 1
            if count == 4:
                Path("retirement.json").write_bytes(b"{}")
    owner.mutation = drift
    refuse(owner, ["create"])
    assert count == 4


def test_no_unattended_cli_or_echo(owner, capsys):
    assert swap.main([]) == 0
    for args in (["--apply"], ["--apply", "--yes"], ["--apply", "--apply"], ["--project", "NEVER-ECHO"]):
        assert swap.main(args) == 2
    out, err = capsys.readouterr()
    assert "NEVER-ECHO" not in out + err
    assert not owner.calls and not owner.updates


def test_pinned_observer_refuses_local_replacement(tmp_path, monkeypatch):
    monkeypatch.setattr(swap, "__file__", str(tmp_path / "swap.py"))
    (tmp_path / "observe.py").write_bytes(b"raise AssertionError('unreviewed')")
    with pytest.raises(ValueError):
        swap.load_observer()
