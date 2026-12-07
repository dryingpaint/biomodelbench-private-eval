"""Functional/integrity tests of the new format, bounded preparation and rollout."""

import io
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from bmb_eval import confidential as c, large_prepare as lp
from bmb_eval import sealed_stream as framing
from bmb_eval.contract import Contract
from bmb_eval.prepare import DataError
from bmb_eval.sealed_launcher import approved_image
from test_node import hub, provider_files  # noqa: F401 (shared fixtures)


def test_multiple_records_roundtrip_and_final(monkeypatch):
    monkeypatch.setattr(framing, "BLOCK", 23)
    key = os.urandom(32)
    dst = io.BytesIO()
    enc = framing.Writer(dst, "task", key, b"wrapped")
    data = os.urandom(8193)
    for start in range(0, len(data), 57):
        enc.write(data[start : start + 57])
    enc.finish()
    envelope = dst.getvalue()

    def read(blob, task="task"):
        src = io.BytesIO(blob)
        assert src.read(len(framing.MAGIC)) == framing.MAGIC
        with io.BufferedReader(
            framing.Reader(src, task, lambda w: key if w == b"wrapped" else b"")
        ) as r:
            return r.read()

    assert read(envelope) == data
    from nacl.exceptions import CryptoError

    for blob in (
        envelope[:-1],
        envelope + b"x",
        envelope[:80],
        envelope[:-37] + bytes([envelope[-37] ^ 1]) + envelope[-36:],
    ):
        with pytest.raises((ValueError, CryptoError)):
            read(blob)
    with pytest.raises(CryptoError):
        read(envelope, "different-task")


def test_single_cloud_object_and_legacy_worker_read(tmp_path, monkeypatch):
    from google.cloud import storage
    import sys
    from google import cloud

    task = tmp_path / "task"
    data = tmp_path / "data"
    task.mkdir()
    (task / "score.py").write_text("# approved")
    (task / "stale.txt").write_text("not approved")
    data.mkdir()
    (data / "answers.parquet").write_bytes(b"private example")
    node = {"task": "new", "node_id": "n"}
    written = {}
    keys = {}

    def gcloud(*args, **kw):
        if args[:2] == ("kms", "encrypt"):
            keys[b"wrapped"] = kw["input"]
            assert "--plaintext-file=-" in args
            Path(args[args.index("--ciphertext-file") + 1]).write_bytes(b"wrapped")
        else:
            assert args[:2] == ("storage", "cp")
            written[args[3].removeprefix("gs://provider/")] = Path(args[2]).read_bytes()

    monkeypatch.setattr(c, "_gcloud", gcloud)
    c.upload_stream("project", "k", "gs://provider", task, data, node, ["score.py"])
    assert set(written) == {"bmb/new.tar.enc"}
    assert written["bmb/new.tar.enc"].startswith(framing.MAGIC)
    keys[b"wrapped2"] = os.urandom(32)
    written["bmb/old.tar.enc"] = c.encrypt(
        keys[b"wrapped2"], c.pack(task, data, {"task": "old"}), "old"
    )
    written["bmb/old.dek.enc"] = b"wrapped2"

    class Obj:
        generation = 7

        def __init__(self, n):
            self.name = n

        def open(self, mode, **kwargs):
            assert mode == "rb" and kwargs["if_generation_match"] == 7
            return io.BytesIO(written[self.name])

        def download_as_bytes(self):
            return written[self.name]

    bucket = SimpleNamespace(list_blobs=lambda prefix: [Obj(n) for n in written], blob=Obj)
    monkeypatch.setattr(c, "_attested_credentials", lambda env: None)
    monkeypatch.setattr(storage, "Client", lambda **kw: SimpleNamespace(bucket=lambda n: bucket))
    kms = SimpleNamespace(
        decrypt=lambda name, ciphertext: SimpleNamespace(plaintext=keys[ciphertext])
    )
    kmspkg = SimpleNamespace(KeyManagementServiceClient=lambda **kw: kms)
    monkeypatch.setitem(sys.modules, "google.cloud.kms", kmspkg)
    monkeypatch.setattr(cloud, "kms", kmspkg, raising=False)
    dest = tmp_path / "restore"
    dest.mkdir()
    tasks, *_ = c.unseal({"BUCKET": "gs://provider", "KEY": "k"}, dest)
    assert set(tasks) == {"old", "new"}
    assert sorted(p.name for p in tasks["new"][0].iterdir()) == ["score.py"]
    assert (tasks["new"][1] / "answers.parquet").read_bytes() == b"private example"
    # An interrupted replacement is never promoted into the task/data directories.
    written["bmb/new.tar.enc"] = written["bmb/new.tar.enc"][:-1]
    dest = tmp_path / "incomplete"
    dest.mkdir()
    with pytest.raises(ValueError):
        c.unseal({"BUCKET": "gs://provider", "KEY": "k"}, dest)
    assert not (dest / "tasks/new").exists()


def test_streamed_parquet_fixed_split(tmp_path):
    raw = {
        "id": "demo",
        "version": 1,
        "key": ["id"],
        "data": {"samples": "cells.parquet"},
        "inputs": [{"name": "id", "type": "string"}, {"name": "image", "type": "file"}],
        "answers": [
            {"name": "id", "type": "string"},
            {"name": "partition", "type": "string"},
            {"name": "truth", "type": "float"},
        ],
        "outputs": [{"name": "value", "type": "float"}],
        "metrics": [{"name": "r", "type": "float"}],
        "headline": "r",
        "split": {"by_column": "partition"},
    }
    contract = Contract.from_dict(raw)
    data = tmp_path / "source"
    data.mkdir()
    (data / "a.bin").write_bytes(b"x")
    (data / "b.bin").write_bytes(b"y")
    n = 5001

    def rows():
        split = ["validation" if i % 2 else "test" for i in range(n)]
        return pd.DataFrame(
            {
                "id": [str(i) for i in range(n)],
                "image": ["a.bin" if i % 2 else "b.bin" for i in range(n)],
                "truth": [1.0] * n,
                "partition": split,
                "hidden": ["omit"] * n,
            }
        )

    df = rows()
    file = data / "cells.parquet"
    df.to_parquet(file)
    assert lp.supported(contract, data)
    target = tmp_path / "stage"
    target.mkdir()
    val, test, nv, nt = lp.prepare_split(contract, data, target)
    assert (nv, nt) == (2500, 2501)
    for side, name in ((val, "a.bin"), (test, "b.bin")):
        table = pd.read_parquet(side / "samples.parquet")
        assert list(table) == ["id", "image"]
        assert table.image.eq("files/" + name).all()
        assert [p.name for p in (side / "files").iterdir()] == [name]
    assert list(pd.read_parquet(target / "answers.parquet")) == ["id", "partition", "truth"]
    df.loc[n - 1, "id"] = "0"
    df.to_parquet(file)
    second = tmp_path / "dups"
    second.mkdir()
    with pytest.raises(DataError, match="Duplicate"):
        lp.prepare_split(contract, data, second)


def test_only_isolated_node_uses_pilot_image():
    store = Mock()
    store.setting = {
        "confidential": {"digest": "old", "image": "a"},
        "sealed_isolation:pilot": {"task": "synthetic"},
        "sealed_pilot_digest:synthetic:new": {
            "digest": "new",
            "image": "b",
            "pilot_task": "synthetic",
        },
    }.get
    assert approved_image(store, {"digest": "old"}, "existing")["image"] == "a"
    assert approved_image(store, {"digest": "new"}, "existing")["image"] == "a"
    assert approved_image(store, {"digest": "new"}, "pilot")["image"] == "b"
    with pytest.raises(ValueError):
        approved_image(store, {"digest": "old"}, "pilot")


def test_atlas_requires_reviewed_pair_before_executing(tmp_path):
    from contextlib import ExitStack
    from bmb_eval import atlas_intake
    with ExitStack() as stack, pytest.raises(SystemExit, match="No reviewed"):
        atlas_intake.convert(tmp_path, tmp_path, tmp_path, {"files":{"prepare_atlas.py":"unexpected"}}, stack)


def test_atlas_uses_only_temporary_normalized_output(tmp_path, monkeypatch):
    from contextlib import ExitStack
    import hashlib
    from bmb_eval import atlas_intake
    pkg={"files":{"contract.yaml":"example","prepare_atlas.py":"# fixture"}}
    monkeypatch.setattr(atlas_intake, "APPROVED", {tuple(hashlib.sha256(v.encode()).hexdigest()
                                                   for v in pkg["files"].values())})
    raw=tmp_path/"raw"
    raw.mkdir()
    (raw/"paired_images.csv").touch()
    mapping=tmp_path/"mapping.csv"
    mapping.touch()
    home=tmp_path/"client"
    home.mkdir()
    def prepare(argv, **kw):
        assert argv[:3]==[str(home/"bin/uv"), "run","--script"]
        assert Path(argv[3]).read_text()=="# fixture"
        assert argv[4:8]==["--atlas",str(raw),"--mapping",str(mapping)]
        Path(argv[-1]).mkdir()
    monkeypatch.setattr(atlas_intake.subprocess,"run",prepare)
    with ExitStack() as stack:
        dest=atlas_intake.convert(home,raw,mapping,pkg,stack)
        assert dest.is_dir() and dest.is_relative_to(home)
    assert not dest.exists() and list(raw.iterdir())==[raw/"paired_images.csv"]


def test_pilot_cannot_use_default_compute(monkeypatch):
    from bmb_eval import sealed_launcher as launcher

    monkeypatch.setattr(launcher, "_project", lambda: "shared-hub")
    calls = []
    monkeypatch.setattr(launcher, "_call", lambda *args: calls.append(args))
    for project in (None, "shared-hub"):
        result = launcher.launch(
            "node_test", {}, {"pilot_task": "synthetic", "pilot_project": project}
        )
        assert "error" in result and not calls


@pytest.mark.parametrize("response", [
    {"status": "TERMINATED", "labels": {"bmb-role": "sealed-node"}},
    {"error": {"code": 403}},
    {"status": "RUNNING", "labels": {"bmb-pilot-node": "another-node"}},
])
def test_pilot_never_adopts_or_deletes_unknown_vm(monkeypatch, response):
    from bmb_eval import sealed_launcher as launcher
    calls = []
    def call(method, url, *args):
        calls.append(method)
        return response
    monkeypatch.setattr(launcher, "_project", lambda: "shared-hub")
    monkeypatch.setattr(launcher, "_call", call)
    result = launcher.launch("node_test", {}, {"pilot_task":"example","pilot_project":"dedicated"})
    assert "error" in result and calls == ["GET"]


@pytest.mark.parametrize(("stderr", "missing"), [
    (b"ERROR: (gcloud.kms.keyrings.describe) NOT_FOUND: Requested entity was not found.", True),
    (b"ERROR: (gcloud.storage.buckets.describe) HTTPError 404: Not Found", True),
    (b"ERROR: (gcloud.storage.buckets.describe) example not found: 404.\n", True),
    (b"ERROR: (gcloud.storage.buckets.describe) another-name not found: 404.", False),
    (b"ERROR: (gcloud.storage.buckets.describe) HTTPError 403: Forbidden for project team-404", False),
    (b"ERROR: connection timed out", False),
])
def test_pilot_resource_probe_never_guesses(monkeypatch, stderr, missing):
    monkeypatch.setattr(c.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=1, stderr=stderr))
    if missing:
        assert not c._exists("storage", "buckets", "describe", "example", project="team", strict=True)
    else:
        with pytest.raises(c.GcloudError, match="Cannot verify"):
            c._exists("storage", "buckets", "describe", "example", project="team", strict=True)


def test_pilot_resource_created_by_someone_else_is_never_adopted(monkeypatch):
    calls, owned = [], []
    def gcloud(*args, **kwargs):
        calls.append(args)
        if args[:3] == ("storage", "buckets", "create"):
            raise c.GcloudError("409: occupied")
        return ""
    monkeypatch.setattr(c, "_gcloud", gcloud)
    monkeypatch.setattr(c, "_exists", lambda *a, **kw: True)
    for _attempt in range(2):
        with pytest.raises(c.GcloudError, match="409"):
            c.setup_provider_cloud("test-project", "sha256:" + "1" * 64, "sa@test.example", True,
                                   namespace="0123456789abcdef", created=owned, record_created=owned.append)
    assert owned == ["ring", "key"]
    assert not any("update" in cmd or "add-iam-policy-binding" in cmd for cmd in calls)


def test_opt_in_provider_preflight_and_connect(hub, provider_files, tmp_path, monkeypatch):  # noqa: F811
    from test_node import _split_task
    from bmb_eval import cli
    import hashlib

    store, url = hub
    source, _ = provider_files
    task = _split_task(tmp_path, name="stream_demo")
    code, _ = store.add_enrollment(task)
    digest = "sha256:" + "a" * 64
    feature = {
        "digest": digest,
        "gpu_preview": True,
        "workload_sa": "sim@sim",
        "pilot_task": "stream_demo",
        "bundle_format": 2,
    }
    store.set_setting("sealed_pilot:stream_demo", feature)
    pool = "bmb-s-" + hashlib.sha256(("bmb-stream:" + code).encode()).hexdigest()[:16]
    calls = []
    monkeypatch.setattr(c, "check_gcloud", lambda _: None)
    monkeypatch.setattr(c, "_enable_provider_apis", lambda _: None)
    monkeypatch.setattr(c, "_exists", lambda *a, **kw: True)
    monkeypatch.setattr(c, "setup_provider_cloud", lambda *a, **kw: calls.append("cloud"))
    args = [
        "connect-confidential",
        f"{url}/c/{code}",
        "--dir",
        str(tmp_path / "new"),
        "--project",
        "sim",
        "--data",
        str(source),
        "--yes",
        "--require-streaming",
        "--expect-contract-sha256",
        hashlib.sha256((task / "contract.yaml").read_bytes()).hexdigest(),
    ]
    with pytest.raises(SystemExit, match="image changed"):
        cli.main(args + ["--expect-image-digest", "sha256:" + "b" * 64])
    assert calls == [] and store.enrollment(code)[2] is None
    args += ["--expect-image-digest", digest]
    with pytest.raises(SystemExit, match="already in use"):
        cli.main(args)
    assert calls == [] and store.enrollment(code)[2] is None
    monkeypatch.setattr(c, "_exists", lambda *a, **kw: False)

    def cloud(*a, **kw):
        assert "bmb-s-" + kw["namespace"] == pool
        return {
            "PROVIDER_PROJECT_NUMBER": "123",
            "POOL": pool,
            "PROVIDER_ID": "attestation",
            "KEY": "projects/sim/locations/test/keyRings/" + pool + "/cryptoKeys/data",
            "BUCKET": "gs://sim-" + pool,
        }

    monkeypatch.setattr(c, "setup_provider_cloud", cloud)

    def upload(project, key, bucket, td, dd, node, files):
        out = io.BytesIO()
        dek = os.urandom(32)
        c.pack_stream(out, td, dd, node, dek, b"wrap", files)
        out.seek(len(framing.MAGIC))
        n = c.unpack_stream(
            out, node["task"], lambda _: dek, tmp_path / "unsealed/task", tmp_path / "unsealed/data"
        )
        calls.append(n["node_id"])

    monkeypatch.setattr(c, "upload_stream", upload)
    cli.main(args)
    assert calls == [store.enrollment(code)[2]]
    assert store.setting("sealed_isolation:" + calls[0])["task"] == "stream_demo"
    assert store.setting("confidential") is None


def test_pilot_cloud_setup_never_addresses_legacy_resources(monkeypatch):
    ns = "0123456789abcdef"
    pool = "bmb-s-" + ns
    bucket = "gs://example-" + pool
    calls = []

    def gcloud(*args, **kw):
        calls.append(args)
        if args[:3] == ("iam", "workload-identity-pools", "describe"):
            return "projects/123/locations/global/workloadIdentityPools/" + pool
        if args[:3] == ("storage", "buckets", "describe"):
            return "123"
        return ""

    monkeypatch.setattr(c, "_gcloud", gcloud)
    monkeypatch.setattr(c, "_exists", lambda *args, **kw: False)
    pointers = c.setup_provider_cloud(
        "example", "sha256:" + 64 * "1", "sa@test.example", True, namespace=ns
    )
    assert pointers["BUCKET"] == bucket
    assert pointers["POOL"] == pool and "/keyRings/" + pool + "/" in pointers["KEY"]
    assert ("storage", "buckets", "update", bucket, "--versioning") in calls
    for cmd in calls:
        assert not set(cmd) & {
            "gs://example-bmb-data",
            "bmb-eval",
            "bmb",
            "delete",
            "remove-iam-policy-binding",
        }
    calls.clear()
    monkeypatch.setattr(
        c,
        "_gcloud",
        lambda *a, **k: "999" if a[:3] == ("storage", "buckets", "describe") else gcloud(*a, **k),
    )
    with pytest.raises(c.GcloudError, match="ownership"):
        c.setup_provider_cloud("example", "sha256:" + 64 * "1", "sa@test.example", True, namespace=ns)
    assert not any("add-iam-policy-binding" in cmd or "--versioning" in cmd for cmd in calls)


def test_scoped_publish_does_not_mutate_other_enrollment(
    hub,
    provider_files,
    tmp_path,
    monkeypatch,  # noqa: F811
):  # noqa: F811
    import json
    import sys
    from bmb_eval import hub as hubmod
    from bmb_eval.node import HubAPI, HubError
    from test_node import _split_task

    store, url = hub
    old = {"image": "legacy@sha256:" + "1" * 64, "digest": "sha256:" + "1" * 64}
    store.set_setting("confidential", old)
    store.set_setting("confidential_provenance", {"previous": True})
    _, other = provider_files
    oldcode, _ = store.add_enrollment(other)
    other_id = HubAPI(url).activate(oldcode, "existing")["node_id"]
    store.q(
        "UPDATE nodes SET confidential=? WHERE id=?",
        (json.dumps({"BUCKET": "gs://old", "digest": old["digest"]}), other_id),
    )
    code, _ = store.add_enrollment(_split_task(tmp_path, name="pilot"))
    before = (
        store.enrollment(oldcode),
        store.q("SELECT * FROM node_tasks WHERE node_id=?", (other_id,)),
        store.q("SELECT * FROM nodes WHERE id=?", (other_id,)),
    )
    prov = tmp_path / "test-provenance.json"
    prov.write_text('{"synthetic":true}')
    argv = [
        "bmb-hub",
        "--state",
        str(store.state),
        "confidential-image",
        "r/pilot@sha256:" + "2" * 64,
        "--source",
        "example@fixture",
        "--provenance",
        str(prov),
        "--workload-sa",
        "synthetic",
        "--stream-bundles",
    ]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit, match="global streaming"):
        hubmod.main()
    monkeypatch.setattr(sys, "argv", argv + ["--for-task", "pilot"])
    with pytest.raises(SystemExit, match="dedicated"):
        hubmod.main()
    monkeypatch.setattr(sys, "argv", argv + ["--for-task", "pilot", "--upload-only"])
    hubmod.main()
    api = HubAPI(url)
    assert api._req("GET", "/v1/confidential") == old
    assert api._req("GET", "/v1/confidential/provenance") == {"previous": True}
    pilot = api._req("GET", "/v1/confidential?task=pilot")
    assert pilot["bundle_format"] == 2 and pilot["pilot_task"] == "pilot"
    assert pilot["upload_only"] is True and pilot["pilot_project"] is None
    with pytest.raises(HubError, match="requires the isolated uploader"):
        api.activate(code, "old-client")
    assert store.enrollment(code)[2] is None
    with pytest.raises(KeyError, match="repurposed"):
        store.activate(code, other_id, "shared", isolated=True)
    creds = api._req("POST", "/v1/enroll/" + code, {"name": "pilot", "isolated": True})
    new_id = creds["node_id"]
    with pytest.raises(KeyError):
        store.activate(oldcode, new_id, "second")
    nid = HubAPI(url, creds["secret"])
    pointers = {
        "PROVIDER_PROJECT_NUMBER": "123",
        "POOL": "bmb-eval",
        "PROVIDER_ID": "attestation",
        "KEY": "projects/example/locations/us-central1/keyRings/bmb/cryptoKeys/data",
        "BUCKET": "gs://example-bmb-data",
        "digest": pilot["digest"],
    }
    with pytest.raises(HubError):
        nid._req("POST", "/v1/node/confidential", pointers)
    ns = store.setting("sealed_isolation:" + new_id)["namespace"]
    ring = "bmb-s-" + ns
    nid._req(
        "POST",
        "/v1/node/confidential",
        {
            **pointers,
            "POOL": ring,
            "BUCKET": "gs://example-" + ring,
            "KEY": "projects/example/locations/us-central1/keyRings/" + ring + "/cryptoKeys/data",
        },
    )
    from bmb_eval import sealed_launcher as launcher
    store.q("INSERT INTO submissions(id,task,agent,created,status,manifest_id) VALUES(?,?,?,?,?,?)",
            ("queued-example","pilot","example-agent",1,"queued","example-manifest"))
    future = 10**10
    assert new_id not in dict(launcher.due(store, now=future))
    with pytest.raises(ValueError, match="Upload only"):
        launcher.approved_image(store, {"digest": pilot["digest"]}, new_id)
    monkeypatch.setattr(launcher, "_project", lambda: pytest.fail("looked up GPU project"))
    assert "Upload only" in launcher.launch(new_id, {}, pilot, project="shared")["error"]
    # Enabling compute is a separate operator decision, using the already-approved image.
    monkeypatch.setattr(sys, "argv", argv + ["--for-task", "pilot", "--pilot-project", "bmb-test-only"])
    hubmod.main()
    assert launcher.approved_image(store, {"digest": pilot["digest"]}, new_id)["pilot_project"] == "bmb-test-only"
    assert new_id in dict(launcher.due(store, now=future))
    monkeypatch.setattr(sys, "argv", argv + ["--for-task", "pilot", "--upload-only"])
    with pytest.raises(SystemExit, match="active evaluation node"):
        hubmod.main()
    assert before == (
        store.enrollment(oldcode),
        store.q("SELECT * FROM node_tasks WHERE node_id=?", (other_id,)),
        store.q("SELECT * FROM nodes WHERE id=?", (other_id,)),
    )
