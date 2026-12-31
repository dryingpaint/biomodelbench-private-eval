"""Offline only: fictional metadata, no credentials, no calls, no actual approval."""
import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess

import pytest

from bmb_eval import confidential, enable_pool_config as pool, enable_shared as e, sealed_shards

SCRIPT = Path(__file__).resolve().parents[1] / "deploy/confidential/enable/approve.py"
spec = importlib.util.spec_from_file_location("partner", SCRIPT)
kit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kit)
NOW = 1798767890
CURRENT = "9007199254740995"
GEN = "9007199254740999"
PLAN = {
    "slots": 5, "generation": "a" * 32, "boots": [f"{i:032x}" for i in range(1, 6)],
    "digest": "sha256:" + "f" * 64, "source": "b" * 40,
    "seed_generation": CURRENT, "seed_sha256": "d" * 64,
}
MANIFEST = pool.canonical(PLAN).encode()
REAL_VERIFIER = getattr(kit, "build_verifier", None)


def fake_verify(raw, *, source, digest):
    """Observe the binding only. No signatures or authorizations are generated."""
    assert source == kit.REPO + PLAN["source"]
    assert digest == PLAN["digest"]
    return sha(raw)


def sha(data):
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def evidence(tmp_path):
    """Only exercise byte bindings. These are deliberately NOT signed approvals."""
    values = {}
    for kind in ("retirement", "readiness"):
        stub = dict(kind=kind, generation=PLAN["generation"], manifest_sha256=sha(MANIFEST),
                    hub_fingerprint="8" * 64, record_sha256=sha(kind.encode()))
        values[kind] = json.dumps(stub).encode()
    values["provenance"] = b'{"provenance_summary":{"provenance":[{"offline":true}]}}'
    for kind, data in values.items():
        (tmp_path / (kind + ".json")).write_bytes(data)
    return values


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def block(*args, **kwargs):
        pytest.fail("offline kit must not start a subprocess or make a network call")

    monkeypatch.setattr(socket, "socket", block)
    monkeypatch.setattr(subprocess, "Popen", block)
    monkeypatch.setattr(kit.time, "time", lambda: NOW)
    monkeypatch.setattr(kit, "build_verifier", lambda: fake_verify)


def test_exact_pins():
    assert kit.BUCKET == e.POINTERS["BUCKET"].removeprefix("gs://")
    assert kit.PROJECT == e.POINTERS["KEY"].split("/")[1]
    assert kit.NUMBER == e.POINTERS["PROVIDER_PROJECT_NUMBER"]
    assert kit.RING == e.POINTERS["POOL"]
    assert kit.OLD == e.DIGEST
    assert kit.SEED == confidential.SealedState(None, None, None, e.NODE).name
    assert kit.WRAPPED == f"{confidential.PREFIX}/state.dek.enc"
    assert kit.SHARDS == f"{confidential.PREFIX}/{e.TASK}{sealed_shards.MANIFEST_SUFFIX}"
    for digest in (e.DIGEST, PLAN["digest"]):
        assert kit.condition(digest) == confidential.attestation_condition(
            digest, e.RELEASE["workload_sa"], e.RELEASE["gpu_preview"])


@pytest.fixture
def record(evidence):
    # This metadata is not a credential. CLI verification can only compare records.
    review = {
        "manifest_sha256": sha(MANIFEST), "generation": PLAN["generation"],
        "hub_fingerprint": "8" * 64, "retirement_sha256": sha(evidence["retirement"]),
        "readiness_sha256": sha(evidence["readiness"]), "provenance_sha256": sha(evidence["provenance"]),
        "image": e.RELEASE["image"].split("@")[0] + "@" + PLAN["digest"],
        "source": e.RELEASE["source"].split("@")[0] + "@" + PLAN["source"],
        "v7_package_sha256": e.V7_PACKAGE_SHA256, "v7_generation": "110",
        "wrapped_generation": "120", "issued_at": NOW - 30, "expires_at": NOW + 300,
    }
    observed = {
        "checked_at": NOW - 2, "project": kit.PROJECT,
        "pool": {"name": kit.POOL, "state": "ACTIVE"},
        "providers": [{
            "name": kit.POOL + "/providers/attestation", "state": "ACTIVE",
            "attributeMapping": {"google.subject": "assertion.sub"},
            "attributeCondition": kit.condition(e.DIGEST),
            "oidc": {"issuerUri": "https://confidentialcomputing.googleapis.com/",
                     "allowedAudiences": ["https://sts.googleapis.com"]},
        }],
        "bucket": {"name": kit.BUCKET, "projectNumber": kit.NUMBER,
                   "versioning": {"enabled": True},
                   "iamConfiguration": {"publicAccessPrevention": "enforced",
                                        "uniformBucketLevelAccess": {"enabled": True}}},
        "state": {"bucket": kit.BUCKET, "name": kit.SEED, "generation": CURRENT,
                  "sha256": PLAN["seed_sha256"]},
        "wrapped": {"bucket": kit.BUCKET, "name": kit.WRAPPED, "generation": "120"},
        "shards": {"bucket": kit.BUCKET, "name": kit.SHARDS, "generation": "110"},
        "versions": [], "ledger_versions": [],
    }
    return review, observed


def uploaded(observed):
    observed["versions"] = [{"bucket": kit.BUCKET, "name": kit.OBJECT, "generation": GEN,
                             "sha256": sha(MANIFEST), "timeCreated": "2027-01-01T01:44:30Z",
                             "metageneration": "1",
                             "metadata": {"v7-generation": "110", "wrapped-generation": "120"}}]


@pytest.fixture
def invoke(tmp_path, monkeypatch, capsys, record):
    monkeypatch.chdir(tmp_path)
    review, observed = record

    def run(*args, manifest=MANIFEST, confirm=True, ok=False):
        Path("enable-pool-v1.json").write_bytes(manifest)
        raw = json.dumps(review).encode()
        Path("review.json").write_bytes(raw)
        Path("observed.json").write_text(json.dumps(observed))
        if confirm:
            args += ("--confirm-reviewed", sha(raw))
        code = kit.main(list(args))
        out, err = capsys.readouterr()
        if ok:
            assert code == 0 and not err, err
        else:
            assert code != 0 and "STOP" in err and not out
        return out

    return run


def test_default_inspection_requires_only_manifest(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    for slots in (1, 5):
        raw = pool.canonical(dict(PLAN, slots=slots, boots=PLAN["boots"][:slots])).encode()
        Path("enable-pool-v1.json").write_bytes(raw)
        assert kit.main([]) == 0
        out = capsys.readouterr().out
        assert sha(raw) in out and "gcloud" not in out and "not approval" in out
        assert PLAN["generation"] not in out and PLAN["boots"][0] not in out


@pytest.mark.parametrize("change", [
    {"slots": True, "boots": ["1" * 32]}, {"slots": 5.0}, {"slots": 4},
    {"boots": ["1" * 32] * 5}, {"boots": [True] * 5}, {"boots": "12345"},
    {"source": "b" * 39}, {"source": "B" * 40}, {"digest": e.DIGEST},
    {"digest": "sha256:" + "f" * 64 + "' || true"}, {"generation": "g" * 32},
    {"seed_generation": "01"}, {"seed_generation": 5}, {"seed_generation": "0"},
    {"seed_sha256": None}, {"auto_update": True},
])
def test_bad_manifest(change, invoke):
    raw = json.dumps(dict(PLAN, **change), sort_keys=True, separators=(",", ":")).encode()
    invoke(confirm=False, manifest=raw)


@pytest.mark.parametrize("raw", [
    MANIFEST + b"\n", b"\xef\xbb\xbf" + MANIFEST, json.dumps(PLAN).encode(),
    b'{"slots":5,' + MANIFEST[1:], b'{"secret":"NEVER-ECHO"}', b"\xff", b"[]" * 5000,
    b"[" * 1500 + b"]" * 1500, b"null", b"[]",
])
def test_noncanonical_refused(raw, invoke):
    invoke(confirm=False, manifest=raw)


def test_separated_plans_and_postcheck(invoke, record):
    review, observed = record
    upload = invoke("--plan-upload", ok=True)
    assert "update-oidc" not in upload and upload.count("gcloud ") == 1
    fields = shlex.split(next(line for line in upload.splitlines() if line.startswith("gcloud ")))
    md5 = base64.b64encode(hashlib.md5(MANIFEST, usedforsecurity=False).digest()).decode()
    assert fields == ["gcloud", "storage", "cp", "./enable-pool-v1.json",
                      e.POINTERS["BUCKET"] + "/bmb/enable-pool-v1.json",
                      "--if-generation-match=0", "--print-created-message", "--content-md5=" + md5,
                      "--custom-metadata=v7-generation=110,wrapped-generation=120",
                      "--project=" + kit.PROJECT]
    invoke("--plan-condition", "--uploaded-generation", GEN)
    uploaded(observed)
    invoke("--plan-upload")
    invoke("--plan-condition")
    invoke("--plan-condition", "--uploaded-generation", "1")
    condition = invoke("--plan-condition", "--uploaded-generation", GEN, ok=True)
    assert condition.count("gcloud ") == 1 and "storage cp" not in condition
    args = shlex.split(next(line for line in condition.splitlines() if line.startswith("gcloud ")))
    assert args == ["gcloud", "iam", "workload-identity-pools", "providers", "update-oidc",
                    e.POINTERS["PROVIDER_ID"], "--location=global",
                    "--workload-identity-pool=" + e.RING, "--project=" + kit.PROJECT,
                    "--attribute-condition=" + kit.condition(PLAN["digest"])]
    invoke("--verify", "--uploaded-generation", GEN)
    observed["providers"][0]["attributeCondition"] = kit.condition(PLAN["digest"])
    invoke("--plan-condition", "--uploaded-generation", GEN)
    result = invoke("--verify", "--uploaded-generation", GEN, ok=True)
    assert "gcloud" not in result and "not approval" in result


@pytest.mark.parametrize("field", [
    "manifest_sha256", "hub_fingerprint", "retirement_sha256", "readiness_sha256",
    "provenance_sha256", "generation", "source", "image", "v7_generation",
    "v7_package_sha256", "wrapped_generation", "issued_at", "expires_at",
])
def test_missing_or_changed_review(field, record, invoke):
    review, _ = record
    del review[field]
    invoke("--plan-upload")
    review[field] = "changed"
    invoke("--plan-upload")


def test_no_implicit_confirmation(record, invoke):
    invoke("--plan-upload", confirm=False)
    invoke("--plan-upload", "--confirm-reviewed", "f" * 64, confirm=False)
    _, observed = record
    observed["providers"].append(dict(observed["providers"][0]))
    invoke("--plan-upload")


@pytest.mark.parametrize("path,value", [
    ("project", "wrong"), ("checked_at", NOW + 1), ("checked_at", NOW - 31),
    ("pool.name", "other"), ("pool.disabled", True), ("pool.state", "DELETED"),
    ("providers.0.name", kit.POOL + "/providers/other"), ("providers.0.state", "DELETED"),
    ("providers.0.disabled", 0), ("providers.0.disabled", True), ("providers.0.actorProviders", ["x"]),
    ("providers.0.attributeMapping", {"google.subject": "assertion.email"}),
    ("providers.0.attributeCondition", kit.condition(e.DIGEST) + " || true"),
    ("providers.0.oidc.allowedAudiences", []), ("providers.0.oidc.jwksJson", "x"),
    ("providers.0.oidc.issuerUri", "other"), ("bucket.name", "other"),
    ("bucket.versioning.enabled", 1), ("bucket.projectNumber", 599875669868),
    ("bucket.iamConfiguration.publicAccessPrevention", "inherited"),
    ("bucket.iamConfiguration.uniformBucketLevelAccess.enabled", False),
    ("state.name", "bmb/state.enc"), ("state.generation", "9007199254740996"),
    ("state.bucket", "other"), ("state.sha256", "e" * 64), ("wrapped.generation", "100"),
    ("shards.name", "other"), ("versions", None), ("versions", [{}]),
    ("ledger_versions", ["prior"]),
])
def test_mismatched_snapshot(path, value, record, invoke):
    target = record[1]
    parts = path.split(".")
    for part in parts[:-1]:
        target = target[int(part) if part.isdigit() else part]
    target[parts[-1]] = value
    invoke("--plan-upload")


@pytest.mark.parametrize("change", [
    {"sha256": "b" * 64}, {"generation": int(GEN)}, {"timeCreated": "2020-12-10T00:00:00Z"},
    {"name": "other"}, {"bucket": "other"}, {"timeCreated": "2030-12-10T00:00:00Z"},
    {"timeCreated": "2027-01-01T01443000Z"}, {"timeCreated": "2027-01-01T01:44:30+00:00"},
    {"timeCreated": "2027-01-01T01:44:30.Z"},
])
def test_wrong_readback(change, record, invoke):
    uploaded(record[1])
    record[1]["versions"][0].update(change)
    invoke("--plan-condition", "--uploaded-generation", GEN)


@pytest.mark.parametrize("change", [
    {"metadata": {}}, {"metadata": None}, {"metageneration": "2"}, {"metageneration": 1},
    {"metadata": {"v7-generation": 110, "wrapped-generation": "120"}},
    {"metadata": {"v7-generation": "110", "wrapped-generation": "121"}},
    {"metadata": {"v7-generation": "110", "wrapped-generation": "120", "unknown": "x"}},
])
def test_carrier_binding(change, record, invoke):
    observed = record[1]
    uploaded(observed)
    observed["versions"][0].update(change)
    invoke("--plan-condition", "--uploaded-generation", GEN)
    observed["providers"][0]["attributeCondition"] = kit.condition(PLAN["digest"])
    invoke("--verify", "--uploaded-generation", GEN)


@pytest.mark.parametrize("p", ["retirement", "readiness", "provenance"])
def test_missing_or_substituted_proof(p, invoke):
    proof = Path(p + ".json")
    proof.unlink()
    invoke("--plan-upload")
    proof.write_bytes(b"[]")
    invoke("--plan-upload")


@pytest.mark.parametrize("field", ["generation", "manifest_sha256", "hub_fingerprint", "kind"])
def test_attestation_must_bind_review(field, record, invoke):
    path = Path("retirement.json")
    obj = json.loads(path.read_bytes())
    obj[field] = "0" * 64
    changed = json.dumps(obj).encode()
    path.write_bytes(changed)
    record[0]["retirement_sha256"] = sha(changed)
    invoke("--plan-upload")


def test_rejects_same_historical_code(record, invoke):
    source = e.RELEASE["source"]
    changed = kit.canonical(dict(PLAN, source=source.split("@")[1]))
    record[0].update(source=source, manifest_sha256=sha(changed))
    invoke("--plan-upload", manifest=changed)


def test_no_new_authority_cli(capfd):
    for bad in [["--apply"], ["--auto-update"], ["--project", "NEVER-ECHO"],
                ["--plan-upload", "--plan-upload"], ["--verify", "--plan-condition"],
                ["--instructions", "--confirm-reviewed", "NEVER-ECHO"],
                ["--plan-u"], ["--confirm-reviewed", "NEVER-ECHO"]]:
        assert kit.main(bad) == 2
        out, err = capfd.readouterr()
        assert not out and "STOP" in err and "NEVER-ECHO" not in err


def test_guidance_prints_roles_not_mutations(capsys):
    assert kit.main(["--instructions"]) == 0
    out = capsys.readouterr().out
    assert "Before retirement" in out and "After retirement" in out
    assert "verify_build.py" in out and "retirement.json" in out and "readiness.json" in out
    assert "gcloud storage cp" not in out and "update-oidc" not in out
    assert "5 to 1" in out and "never overwrite" in out


def test_actual_pinned_verifier_refuses_unsigned_stub(monkeypatch, invoke):
    assert REAL_VERIFIER is not None
    assert sha(SCRIPT.with_name("verify_build.py").read_bytes()) == kit.VERIFIER_SHA256
    monkeypatch.setattr(kit, "build_verifier", REAL_VERIFIER)
    invoke("--plan-upload")


def test_replaced_verifier_not_executed(tmp_path, monkeypatch, invoke):
    monkeypatch.setattr(kit, "__file__", str(tmp_path / "approve.py"))
    (tmp_path / "verify_build.py").write_bytes(b"raise AssertionError('not reviewed')")
    monkeypatch.setattr(kit, "build_verifier", REAL_VERIFIER)
    invoke("--plan-upload")


def test_verifier_must_return_same_exact_provenance(monkeypatch, invoke):
    monkeypatch.setattr(kit, "build_verifier", lambda: lambda *a, **kw: "0" * 64)
    invoke("--plan-upload")


@pytest.mark.parametrize("name", [
    "enable-pool-v1.json", "review.json", "provenance.json", "retirement.json", "readiness.json",
])
def test_evidence_drift_during_build_check(monkeypatch, invoke, name):
    def drift(raw, **kwargs):
        Path(name).write_bytes(b"not the reviewed input")
        return sha(raw)

    monkeypatch.setattr(kit, "build_verifier", lambda: drift)
    invoke("--plan-upload")


def test_expired_during_build_check(monkeypatch, invoke):
    def slow(raw, **kwargs):
        monkeypatch.setattr(kit.time, "time", lambda: NOW + 300)
        return sha(raw)

    monkeypatch.setattr(kit, "build_verifier", lambda: slow)
    invoke("--plan-upload")


def test_action_requires_a_valid_stage(record):
    uploaded(record[1])
    with pytest.raises(kit.Refusal):
        kit.check_observations(record[1], record[0], PLAN, "anything", GEN, NOW)


@pytest.mark.parametrize("link", ["hard", "symbolic"])
def test_manifest_file_not_shared(tmp_path, link):
    source = tmp_path / "original"
    source.write_bytes(MANIFEST)
    path = tmp_path / kit.FILE
    if link == "hard":
        os.link(source, path)
    else:
        path.symlink_to(source)
    with pytest.raises(kit.Refusal):
        kit.inspect_manifest(path)


def test_no_implicit_recovery(record, invoke):
    raw = kit.canonical(dict(PLAN, slots=1, boots=PLAN["boots"][:1]))
    record[0]["manifest_sha256"] = sha(raw)
    invoke("--plan-upload", manifest=raw)


def test_generated_metadata_accepted_by_real_worker(invoke):
    from types import SimpleNamespace
    from bmb_eval.enable_pool import Permit

    args = shlex.split(next(line for line in invoke("--plan-upload", ok=True).splitlines()
                            if line.startswith("gcloud ")))
    meta, = (arg.split("=", 1)[1] for arg in args if arg.startswith("--custom-metadata="))
    pins = dict(item.split("=") for item in meta.split(","))
    objects = {
        kit.OBJECT: SimpleNamespace(size=len(MANIFEST), generation=int(GEN), metageneration=1,
                                    metadata=pins),
        kit.SHARDS: SimpleNamespace(generation=110),
        kit.WRAPPED: SimpleNamespace(generation=120),
        kit.SEED: SimpleNamespace(generation=int(CURRENT)),
    }

    def readback(**kw):
        assert kw == {"if_generation_match": int(GEN), "if_metageneration_match": 1,
                      "raw_download": True, "retry": None}
        return MANIFEST

    def get_blob(name, *, retry):
        assert retry is None
        return objects[name]

    blob = SimpleNamespace(download_as_bytes=readback)
    bucket = SimpleNamespace(name=kit.BUCKET, get_blob=get_blob, blob={kit.OBJECT: blob}.__getitem__)
    permit = Permit(bucket, PLAN)
    assert permit.verify()
    objects[kit.WRAPPED].generation += 1
    with pytest.raises(ValueError):
        permit.verify()


def test_expiration_and_stale_observations(record, invoke):
    review, observed = record
    review["expires_at"] = NOW
    invoke("--plan-upload")
    review["expires_at"] = NOW + 3600
    invoke("--plan-upload")
    review["issued_at"] = NOW - 700
    review["expires_at"] = NOW + 1
    observed["checked_at"] = NOW - 301
    invoke("--plan-upload")


@pytest.mark.parametrize("file", ["retirement", "provenance", "readiness"])
def test_duplicate_proof_key(file, record, invoke):
    path = Path(file + ".json")
    changed = b'{"extra":true,"extra":false,' + path.read_bytes()[1:]
    path.write_bytes(changed)
    record[0][file + "_sha256"] = sha(changed)
    invoke("--plan-upload")


@pytest.fixture
def observer(tmp_path, monkeypatch, record):
    """Use a fixed command double. No SDK, account or provider access, even for success."""
    monkeypatch.chdir(tmp_path)
    spec = importlib.util.spec_from_file_location("observer", SCRIPT.with_name("observe.py"))
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    monkeypatch.setattr(tool.kit, "build_verifier", lambda: fake_verify)
    review, observed = record
    Path("review.json").write_bytes(json.dumps(review).encode())
    Path("enable-pool-v1.json").write_bytes(MANIFEST)
    arguments = ["--owner-read-only", "--confirm-reviewed", sha(Path("review.json").read_bytes()),
                 "--seed-sha256", PLAN["seed_sha256"]]
    calls = []
    changes = {}

    def run(cmd, **kw):
        calls.append(cmd)
        assert cmd[0] == "gcloud"
        assert kw["stdin"] == kw["stderr"] == subprocess.DEVNULL
        assert kw["stdout"] == subprocess.PIPE and kw["timeout"] <= 60
        assert "--project=" + kit.PROJECT in cmd and "--quiet" in cmd
        assert any(arg.startswith("--format=json(") for arg in cmd)
        assert not {"cp", "cat", "auth", "config", "update-oidc", "add-iam-policy-binding"} & set(cmd)
        assert all(value not in " ".join(cmd) for value in (arguments[2], arguments[4]))
        if cmd[1:4] == ["iam", "workload-identity-pools", "describe"]:
            assert cmd[4] == kit.RING and "--location=global" in cmd
            field = "pool"
            value = observed[field]
        elif cmd[1:5] == ["iam", "workload-identity-pools", "providers", "list"]:
            assert "--workload-identity-pool=" + kit.RING in cmd and "--location=global" in cmd
            field = "providers"
            value = observed[field]
        elif cmd[1:4] == ["storage", "buckets", "describe"]:
            assert cmd[4] == e.POINTERS["BUCKET"] and "--raw" in cmd
            field = "bucket"
            value = observed[field]
        elif cmd[1:4] == ["storage", "objects", "list"]:
            assert cmd[4] == e.POINTERS["BUCKET"] + "/bmb/enable-pool-**"
            assert "--exhaustive" in cmd and "--raw" in cmd
            field = "deleted" if "--soft-deleted" in cmd else "inventory"
            value = [] if field == "deleted" else [
                {k: row[k] for k in ("name", "generation", "bucket")} for row in observed["versions"]
            ]
        else:
            assert cmd[1:4] == ["storage", "objects", "describe"] and "--raw" in cmd
            names = {kit.SEED: "state", kit.SHARDS: "shards", kit.WRAPPED: "wrapped", kit.OBJECT: "target"}
            field = names[cmd[4].removeprefix(e.POINTERS["BUCKET"] + "/")]
            if field == "target":
                value = dict(observed["versions"][0], size=str(len(MANIFEST)),
                             md5Hash=base64.b64encode(hashlib.md5(MANIFEST, usedforsecurity=False).digest()).decode())
            else:
                value = dict(observed[field])
            value.pop("sha256", None)
        if field == changes.get("timeout"):
            raise subprocess.TimeoutExpired("NEVER-ECHO", 15)
        payload = changes.get(field, value)
        output = payload if type(payload) is bytes else json.dumps(payload).encode()
        code = 1 if field == changes.get("error") else 0
        return subprocess.CompletedProcess(cmd, code, stdout=output, stderr=b"NEVER-ECHO")

    monkeypatch.setattr(subprocess, "run", run)
    return tool, arguments, calls, changes


@pytest.mark.parametrize("stage", ["upload", "condition", "verify"])
def test_metadata_only_observer(stage, observer, record, capsys):
    tool, args, calls, _ = observer
    planner_args = ["--confirm-reviewed", args[2]]
    if stage != "upload":
        uploaded(record[1])
        args += ["--uploaded-generation", GEN, "--uploaded-sha256", sha(MANIFEST)]
        planner_args += ["--uploaded-generation", GEN]
    if stage == "verify":
        record[1]["providers"][0]["attributeCondition"] = kit.condition(PLAN["digest"])
        args.append("--after-condition")
    assert tool.main(args) == 0
    out, err = capsys.readouterr()
    assert "observed.json" in out and not err and kit.ACCOUNT not in out
    assert 8 <= len(calls) <= 12
    path = Path("observed.json")
    if os.name == "posix":
        assert path.stat().st_mode & 0o077 == 0
    body = path.read_bytes()
    assert kit.main(planner_args + ["--verify" if stage == "verify" else "--plan-" + stage]) == 0
    count = len(calls)
    assert tool.main(args) != 0
    assert count == len(calls) and body == path.read_bytes()


@pytest.mark.parametrize("stage", ["condition", "verify"])
@pytest.mark.parametrize("suffix", [
    "Z", "+00:00", ".123000+00:00", ".001+00:00", ".123Z",
    "-00:00", "+01:00", "+0000", "", ".1234567+00:00", ".+00:00", "Z+00:00",
])
def test_storage_cli_utc_creation_time(stage, suffix, observer, record):
    tool, args, calls, changes = observer
    uploaded(record[1])
    args += ["--uploaded-generation", GEN, "--uploaded-sha256", sha(MANIFEST)]
    if stage == "verify":
        record[1]["providers"][0]["attributeCondition"] = kit.condition(PLAN["digest"])
        args.append("--after-condition")
    record[1]["versions"][0]["timeCreated"] = "2027-01-01T01:44:30" + suffix
    target = Path("observed.json")
    if suffix in ("Z", "+00:00", ".123000+00:00", ".001+00:00", ".123Z"):
        assert tool.main(args) == 0
        observed = json.loads(target.read_bytes())
        assert observed["versions"][0]["timeCreated"] == (
            "2027-01-01T01:44:30" + suffix.replace("+00:00", "Z"))
        stage_option = "--verify" if stage == "verify" else "--plan-condition"
        assert kit.main(["--confirm-reviewed", args[2], "--uploaded-generation", GEN, stage_option]) == 0
    else:
        assert tool.main(args) != 0 and not target.exists()


def test_observer_no_default_requests(observer):
    tool, args, calls, _ = observer
    for argv in ([], args[1:], args[:1], args[:-2], args[:-1] + ["0" * 64],
                 args + ["--after-condition"], args + ["--uploaded-generation", GEN],
                 args + ["--uploaded-generation", GEN, "--uploaded-sha256", "0" * 64],
                 args + ["--project", "wrong"], args + ["--owner-read-only"]):
        assert tool.main(argv) != 0
        assert not calls
    assert not Path("observed.json").exists()


def test_observer_refuses_before_any_requests_on_invalid_build(observer, monkeypatch):
    tool, args, calls, _ = observer
    monkeypatch.setattr(tool.kit, "build_verifier", REAL_VERIFIER)
    assert tool.main(args) != 0
    assert not calls and not Path("observed.json").exists()


def test_observer_loads_only_pinned_planner(observer, tmp_path):
    tool, _, calls, _ = observer
    assert tool.APPROVE_SHA256 == sha(SCRIPT.read_bytes())
    altered = tmp_path / "approve.py"
    altered.write_bytes(b"raise AssertionError('not reviewed')")
    with pytest.raises(ValueError):
        tool.load_planner(altered)
    assert not calls


@pytest.mark.parametrize("change", [
    {"error": "inventory"}, {"error": "providers"}, {"timeout": "state"}, {"error": "deleted"},
    {"bucket": b"not json NEVER-ECHO"}, {"bucket": b'{"a":1,"a":2}'}, {"providers": []},
    {"inventory": [{}]}, {"deleted": [{}]}, {"inventory": b""}, {"inventory": b"null"},
    {"state": {}}, {"wrapped": None}, {"shards": {"name": "wrong"}},
    {"inventory": [{"name": "NEVER-ECHO", "generation": CURRENT, "bucket": kit.BUCKET}]},
])
def test_observer_stops_on_unknown_state(change, observer, capsys):
    tool, args, _, changes = observer
    changes.update(change)
    assert tool.main(args) != 0
    out, err = capsys.readouterr()
    assert not out and "STOP" in err and "NEVER-ECHO" not in err
    assert not Path("observed.json").exists()


@pytest.mark.parametrize("fault", ["wrong_generation", "md5", "size", "carrier_missing", "old_meta"])
def test_observer_stops_on_drift_after_upload(observer, record, fault):
    tool, args, _, changes = observer
    uploaded(record[1])
    if fault == "wrong_generation":
        changes["inventory"] = [{"name": kit.OBJECT, "generation": CURRENT, "bucket": kit.BUCKET}]
    elif fault == "carrier_missing":
        changes["inventory"] = []
    elif fault == "old_meta":
        record[1]["versions"][0]["metageneration"] = "2"
    else:
        row = dict(record[1]["versions"][0], size=str(len(MANIFEST)),
                   md5Hash=base64.b64encode(hashlib.md5(MANIFEST, usedforsecurity=False).digest()).decode())
        row.pop("sha256")
        row["md5Hash" if fault == "md5" else "size"] = "wrong"
        changes["target"] = row
    assert tool.main(args + ["--uploaded-generation", GEN, "--uploaded-sha256", sha(MANIFEST)]) != 0
    assert not Path("observed.json").exists()
