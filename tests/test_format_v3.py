"""Format v3 with real wire bytes, fake KMS/GCS, and the local synthetic-data runner."""

import hashlib
import io
import json
import os
import struct
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from nacl.exceptions import CryptoError

from bmb_eval import approval, atlas_intake, cli, confidential as c, hub, sealed_launcher as launcher
from bmb_eval import sealed_shards as ss
from bmb_eval.blobs import manifest_for
from bmb_eval.config import Config
from bmb_eval.node import Worker
from test_node import EXAMPLE_BUNDLE, _split_task


TASK = "demo"
MANIFEST = "bmb/demo" + ss.MANIFEST_SUFFIX
ENV = {"BUCKET": "gs://example", "KEY": "example-key"}


def sha(data):
    return hashlib.sha256(data).hexdigest()


class Bucket:
    def __init__(self):
        self.objects = {}
        self.reads = []
        self.uploads = []
        self.keys = {}

    def gcloud(self, *args, project, input=None):
        assert project == "project"
        if args[:2] == ("kms", "encrypt"):
            assert "--plaintext-file=-" in args and len(input) == 32
            wrapped = os.urandom(36)
            self.keys[wrapped] = input
            Path(args[args.index("--ciphertext-file") + 1]).write_bytes(wrapped)
        else:
            assert args[:2] == ("storage", "cp") and input is None
            obj = args[3].removeprefix("gs://example/")
            self.objects[obj] = Path(args[2]).read_bytes()
            self.uploads.append((obj, Path(args[2])))

    def list_blobs(self, prefix):
        return [self.blob(k) for k in sorted(self.objects) if k.startswith(prefix)]

    def blob(self, name):
        def read(start, end, raw_download, if_generation_match=None):
            if name.endswith(ss.MANIFEST_SUFFIX):
                assert if_generation_match == 19
            assert raw_download
            self.reads.append(name)
            return self.objects[name][start:end + 1]

        def opened(mode, *, if_generation_match, chunk_size, raw_download=True):
            assert if_generation_match == 19 and mode == "rb" and raw_download
            self.reads.append(name)
            return io.BytesIO(self.objects[name])

        return SimpleNamespace(name=name, generation=19, open=opened, download_as_bytes=read)

    def manifest(self):
        return ss.read_manifest(self.blob(MANIFEST), TASK, self.keys.__getitem__)


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    from google import cloud
    from google.cloud import storage

    bucket = Bucket()
    kmspkg = SimpleNamespace(KeyManagementServiceClient=lambda **kw: SimpleNamespace(
        decrypt=lambda name, ciphertext: SimpleNamespace(plaintext=bucket.keys[ciphertext])))
    monkeypatch.setitem(sys.modules, "google.cloud.kms", kmspkg)
    monkeypatch.setattr(cloud, "kms", kmspkg, raising=False)
    monkeypatch.setattr(storage, "Client", lambda **kw: SimpleNamespace(bucket=lambda name: bucket))
    monkeypatch.setattr(c, "_attested_credentials", lambda _: None)
    monkeypatch.setattr(c, "_is_tmpfs", lambda path: path.is_relative_to(tmp_path))
    monkeypatch.setattr(ss, "SHARD_RAW_LIMIT", 4096)
    return bucket


def upload(cloud, task, data, task_files):
    node = {"task": TASK, "node_id": "n", "hub": "https://unused.invalid", "secret": "fake"}
    ss.upload_shards("project", ENV["KEY"], ENV["BUCKET"], task, data, node, task_files, cloud.gcloud)


@pytest.fixture
def cohort(tmp_path, cloud):
    files = {
        "task/score.py": b"# approved",
        "task/ref/empty": b"",
        "task/ref/small": b"reference",
        "data/answers.parquet": b"answers",
        "data/answers_files/hidden.bin": b"sensitive",
        "data/inputs_validation/files/large.bin": os.urandom(17123),
        "data/inputs_validation/samples.parquet": b"val",
        "data/inputs_test/samples.parquet": b"held out",
    }
    for rel, content in files.items():
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(content)
    (tmp_path / "task/stale.py").touch()
    upload(cloud, tmp_path / "task", tmp_path / "data", ["ref/small", "ref/empty", "score.py"])
    assert cloud.uploads[-1][0] == MANIFEST
    assert all(not p.exists() for _, p in cloud.uploads)
    return files


def restore(tmp_path, **hooks):
    root = tmp_path / "restore"
    root.mkdir(exist_ok=True)
    return c.unseal(ENV, root, **hooks)[0]


def test_roundtrip_all_files_and_hashes(tmp_path, cloud, cohort):
    manifest, _ = cloud.manifest()
    assert len(manifest["splits"]["meta"]) == 1 and len(manifest["splits"]["val"]) > 4
    assert all(e["raw_len"] <= 4096 for shards in manifest["splits"].values() for e in shards)
    hashes = {}
    task, data, node = restore(tmp_path, extracted_hashes=hashes)[TASK]
    assert node["node_id"] == "n"
    actual = {folder + "/" + p.relative_to(base).as_posix(): p for folder, base in
              (("task", task), ("data", data)) for p in base.rglob("*") if p.is_file()}
    assert actual.keys() == cohort.keys()
    for rel, path in actual.items():
        assert path.read_bytes() == cohort[rel]
        assert hashes[path] == sha(cohort[rel])
        assert path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("limit", ["MAX_TOTAL_BYTES", "MAX_FILES"])
def test_inventory_limits_include_deferred_files_before_creation(tmp_path, cloud, cohort, monkeypatch, limit):
    manifest, dek = cloud.manifest()
    files = [f for split in manifest["files"].values() for f in split]
    maximum = sum(f["size"] for f in files) if limit == "MAX_TOTAL_BYTES" else len(files)
    monkeypatch.setattr(ss, limit, maximum - 1)
    td, dd = tmp_path / "meta-out", tmp_path / "data-out"
    with pytest.raises(ValueError, match="inventory exceeds"):
        ss.extract_splits(cloud, manifest, dek, ("meta", "ans", "val"), td, dd)
    assert not td.exists() and not dd.exists()
    assert not any(name.endswith(".shard") for name in cloud.reads)


@pytest.mark.parametrize("progress", [True, False])
def test_extract_handles_short_writes(tmp_path, cloud, cohort, monkeypatch, progress):
    pwrite = os.pwrite
    def write(fd, data, offset):
        return pwrite(fd, data[:127], offset) if progress else 0
    monkeypatch.setattr(ss.os, "pwrite", write)
    if progress:
        _, dd, _ = restore(tmp_path)[TASK]
        name = "inputs_validation/files/large.bin"
        assert (dd / name).read_bytes() == cohort["data/" + name]
    else:
        with pytest.raises(OSError, match="no progress"):
            restore(tmp_path)


def test_atomic_provider_journal_survives_failed_replacement(tmp_path, monkeypatch):
    path = tmp_path / "provider.json"
    c._write_json_atomic(path, {"secret": "original"})
    def interrupted(tmp, dest):
        assert dest == path and Path(tmp).parent == path.parent
        assert Path(tmp).stat().st_mode & 0o777 == 0o600
        assert json.loads(Path(tmp).read_text()) == {"secret": "new"}
        raise OSError("interrupted")
    with monkeypatch.context() as m:
        m.setattr(os, "replace", interrupted)
        with pytest.raises(OSError, match="interrupted"):
            c._write_json_atomic(path, {"secret": "new"})
    assert json.loads(path.read_text()) == {"secret": "original"}
    assert list(tmp_path.iterdir()) == [path]
    c._write_json_atomic(path, {"secret": "new"})
    assert path.stat().st_mode & 0o777 == 0o600 and json.loads(path.read_text()) == {"secret": "new"}


def test_manifest_precedence_lazy_idempotence(tmp_path, cloud, cohort, monkeypatch):
    monkeypatch.setattr(c, "_gcloud", cloud.gcloud)
    c.upload_stream("project", ENV["KEY"], ENV["BUCKET"], tmp_path / "task", tmp_path / "data",
                    {"task": TASK, "node_id": "legacy"}, ["score.py"])
    assert restore(tmp_path, node_id="another", lazy_test={}) == {}
    assert cloud.reads == [MANIFEST]
    cloud.reads.clear()
    lazy = {}
    task, data, node = restore(tmp_path, node_id="n", lazy_test=lazy)[TASK]
    assert node["has_test_split"] is True and not (data / "inputs_test").exists()
    assert {Path(n).name.split("-")[0] for n in cloud.reads if n.endswith(".shard")} == {"meta", "ans", "val"}
    assert "bmb/demo.tar.enc" not in cloud.reads
    assert yaml.safe_load(c.write_config(tmp_path, {TASK: (task, data, node)}, "image",
                                        tmp_path / "blobs").read_text())["tasks"][TASK]["test_inputs_dir"]
    cloud.reads.clear()
    load = lazy[TASK]
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda _: load(), range(2)))
    assert lazy == {} and len(cloud.reads) == 1 and Path(cloud.reads[0]).name == "test-0000.shard"
    assert (data / "inputs_test/samples.parquet").read_bytes() == b"held out"
    assert (data / "inputs_test").stat().st_mode & 0o777 == 0o711


def test_refuse_disk_extraction_and_unpinned_manifest(tmp_path, cloud, cohort, monkeypatch):
    blob = cloud.blob(MANIFEST)
    blob.generation = None
    with pytest.raises(ValueError, match="pin"):
        ss.read_manifest(blob, TASK, cloud.keys.__getitem__)
    monkeypatch.setattr(c, "_is_tmpfs", lambda p: False)
    with pytest.raises(ValueError, match="tmpfs"):
        restore(tmp_path)
    assert not (tmp_path / "restore/private").exists()


def test_manifest_tamper_and_wrong_task(tmp_path, cloud, cohort):
    with pytest.raises(CryptoError):
        ss.read_manifest(cloud.blob(MANIFEST), "other", cloud.keys.__getitem__)
    cloud.objects["bmb/demo.tar.enc"] = b"no fallback"
    orig = cloud.objects[MANIFEST]
    cloud.objects[MANIFEST] = orig[:-1] + bytes([orig[-1] ^ 1])
    with pytest.raises(CryptoError):
        restore(tmp_path)
    assert set(cloud.reads) == {MANIFEST}


@pytest.mark.parametrize("damage", ["flip", "truncate", "swap", "authenticated-swap", "aad"])
def test_reject_shard_tamper(tmp_path, cloud, cohort, damage):
    manifest, dek = cloud.manifest()
    left, right = manifest["splits"]["val"][:2]
    obj = left["object"]
    if damage == "flip":
        raw = cloud.objects[obj]
        cloud.objects[obj] = raw[:-1] + bytes([raw[-1] ^ 1])
    elif damage == "truncate":
        cloud.objects[obj] = cloud.objects[obj][:-19]
    elif damage in ("swap", "authenticated-swap"):
        cloud.objects[obj] = cloud.objects[right["object"]]
        if damage == "authenticated-swap":
            left.update(comp_len=right["comp_len"], cipher_sha256=right["cipher_sha256"])
    else:
        manifest["task"] = "other"
    with pytest.raises((ValueError, CryptoError)):
        ss.extract_splits(cloud, manifest, dek, ("val",), tmp_path / "stage/t", tmp_path / "stage/d")


def record(name, size, offset, payload):
    path = name.encode()
    return struct.pack(">H", len(path)) + path + struct.pack(">QQI", size, offset, len(payload)) + payload


@pytest.mark.parametrize("damage", ["unexpected", "overlap", "missing", "missing-file", "empty-twice",
                                    "digest", "too-small", "too-large", "raw-cap", "wrong-subtree",
                                    "truncated-record", "ans-prefix"])
def test_reject_malformed_authenticated_shards(tmp_path, cloud, cohort, damage):
    manifest, dek = cloud.manifest()
    split = "ans"
    path = "data/answers.parquet"
    entry, = manifest["splits"][split]
    raw = record(path, 4, 0, b"abcd")
    manifest["files"][split] = [{"path": path, "size": 4, "sha256": sha(b"abcd")}]
    if damage == "unexpected":
        raw += record("data/answers_files/extra", 0, 0, b"")
    elif damage == "overlap":
        raw += record(path, 4, 0, b"a")
    elif damage == "missing":
        raw = record(path, 4, 1, b"bcd")
    elif damage == "missing-file":
        manifest["files"][split].append({"path": "data/answers_files/empty", "size": 0, "sha256": sha(b"")})
    elif damage == "empty-twice":
        manifest["files"][split][0].update(size=0, sha256=sha(b""))
        raw = record(path, 0, 0, b"") * 2
    elif damage == "digest":
        manifest["files"][split][0]["sha256"] = sha(b"oops")
    elif damage in ("wrong-subtree", "ans-prefix"):
        name = "data/inputs_test/x" if damage == "wrong-subtree" else "data/answers.parquet.evil"
        manifest["files"][split][0]["path"] = name
        raw = record(name, 4, 0, b"abcd")
    elif damage == "truncated-record":
        raw = raw[:-1]
    n = len(raw) + {"too-small": -1, "too-large": 1, "raw-cap": ss.SHARD_RAW_LIMIT}.get(damage, 0)
    comp = pa.Codec("zstd").compress(raw, asbytes=True)
    aad = ss.MAGIC + f"shard:{TASK}:{manifest['upload_id']}:{split}:0:{n}".encode()
    cipher = ss._seal(comp, aad, dek)
    entry.update(raw_len=n, comp_len=len(comp), cipher_sha256=sha(cipher))
    cloud.objects[entry["object"]] = cipher
    with pytest.raises((ValueError, OSError)):
        ss.extract_splits(cloud, manifest, dek, (split,), tmp_path / "stage/t", tmp_path / "stage/d")


@pytest.mark.parametrize("name", ["../escape", "/abs", r"refs\file", "link", "parent/file"])
def test_unsafe_provider_path_never_commits(tmp_path, cloud, name):
    task, data = tmp_path / "task", tmp_path / "data"
    task.mkdir()
    data.mkdir()
    (data / "file").touch()
    (task / "link").symlink_to(data / "file")
    (task / "parent").symlink_to(data, target_is_directory=True)
    with pytest.raises((ValueError, OSError)):
        upload(cloud, task, data, [name])
    assert MANIFEST not in cloud.objects


def test_interrupted_upload_keeps_previous_manifest(tmp_path, cloud, cohort):
    committed = cloud.objects[MANIFEST]
    original = cloud.gcloud

    def interrupted(*args, **kw):
        if args[0] == "storage" and "val-0001.shard" in args[-1]:
            raise OSError("interrupted")
        original(*args, **kw)

    cloud.gcloud = interrupted
    with pytest.raises(OSError, match="interrupted"):
        upload(cloud, tmp_path / "task", tmp_path / "data", ["score.py"])
    assert cloud.objects[MANIFEST] == committed
    restore(tmp_path)


@pytest.mark.parametrize("change", ["files", "bytes", "duplicate"])
def test_invalid_replacement_stops_before_first_upload(tmp_path, cloud, cohort, monkeypatch, change):
    before = dict(cloud.objects)
    previous = len(cloud.keys), len(cloud.uploads)
    files = ["ref/small", "ref/empty", "score.py"]
    monkeypatch.setattr(ss, "MAX_FILES", len(cohort))
    monkeypatch.setattr(ss, "MAX_TOTAL_BYTES", sum(map(len, cohort.values())))
    # The reader counts even the test inputs deferred until a final.
    if change == "files":
        (tmp_path / "data/inputs_test/new").touch()
    elif change == "bytes":
        (tmp_path / "data/inputs_test/samples.parquet").write_bytes(b"held out!")
    else:
        files[0] = "score.py"
    with pytest.raises(ValueError, match="inventory"):
        upload(cloud, tmp_path / "task", tmp_path / "data", files)
    assert previous == (len(cloud.keys), len(cloud.uploads))
    assert cloud.objects == before
    restore(tmp_path)


@pytest.mark.parametrize("change", ["added", "missing", "resized", "over_limit"])
def test_inventory_drift_cannot_publish_manifest(tmp_path, cloud, cohort, monkeypatch, change):
    prior = cloud.objects[MANIFEST]
    original = cloud.gcloud
    n = len(cloud.uploads)
    def drift(*args, **kw):
        original(*args, **kw)
        if args[:2] == ("kms", "encrypt"):
            folder = tmp_path / "data/inputs_test"
            if change == "added":
                (folder / "another").touch()
            elif change == "missing":
                (folder / "samples.parquet").unlink()
            else:
                (folder / "samples.parquet").write_bytes(b"held out!")
    if change == "over_limit":
        monkeypatch.setattr(ss, "MAX_TOTAL_BYTES", sum(map(len, cohort.values())))
    cloud.gcloud = drift
    with pytest.raises(ValueError, match="inventory"):
        upload(cloud, tmp_path / "task", tmp_path / "data", ["ref/small", "ref/empty", "score.py"])
    assert all(name != MANIFEST for name, _ in cloud.uploads[n:])
    assert cloud.objects[MANIFEST] == prior
    _, restored, _ = restore(tmp_path)[TASK]
    assert (restored / "inputs_test/samples.parquet").read_bytes() == b"held out"


def test_exact_inventory_limits_accept_replacement(tmp_path, cloud, cohort, monkeypatch):
    prior = cloud.objects[MANIFEST]
    monkeypatch.setattr(ss, "MAX_FILES", len(cohort))
    monkeypatch.setattr(ss, "MAX_TOTAL_BYTES", sum(map(len, cohort.values())))
    upload(cloud, tmp_path / "task", tmp_path / "data", iter(["ref/small", "ref/empty", "score.py"]))
    assert cloud.objects[MANIFEST] != prior
    task, _, _ = restore(tmp_path)[TASK]
    assert (task / "score.py").read_bytes() == b"# approved"


@pytest.mark.parametrize("mutation", ["same_size_data", "same_size_task", "during_read", "package"])
def test_changed_content_does_not_replace_manifest(tmp_path, cloud, cohort, monkeypatch, mutation):
    task, data = tmp_path / "task", tmp_path / "data"
    files = {"score.py": "# approved", "ref/small": {"base64": "cmVmZXJlbmNl"}}
    prior = cloud.objects[MANIFEST]
    original = cloud.gcloud
    if mutation == "package":
        files["score.py"] = "# replaced"
    if mutation == "during_read":
        opened = ss._source_file
        def mutating(base, rel):
            stream = opened(base, rel)
            if rel == "answers.parquet" and len(cloud.keys) > 1:
                read = stream.read
                def change(n):
                    result = read(n)
                    if result:
                        (data / rel).write_bytes(b"mutated")
                    return result
                stream.read = change
            return stream
        monkeypatch.setattr(ss, "_source_file", mutating)

    def change_after_check(*args, **kw):
        original(*args, **kw)
        if args[:2] == ("kms", "encrypt"):
            if mutation == "same_size_task":
                (task / "ref/small").write_bytes(b"different")
            elif mutation == "same_size_data":
                (data / "answers.parquet").write_bytes(b"mutated")
    cloud.gcloud = change_after_check
    with pytest.raises(ValueError):
        upload(cloud, task, data, files)
    assert cloud.objects[MANIFEST] == prior
    restore(tmp_path)


def test_parallel_and_seeded_hashes(tmp_path, monkeypatch):
    folder = tmp_path / "tree"
    (folder / "sub").mkdir(parents=True)
    for rel in ("z", "a", "sub/a", "sub/b"):
        (folder / rel).write_bytes(rel.encode() * 400)
    seq, hashes = hashlib.sha256(), {}
    for p in sorted(folder.rglob("*")):
        if p.is_file():
            hashes[p] = sha(p.read_bytes())
            seq.update(str(p.relative_to(folder)).encode())
            seq.update(hashes[p].encode())
    assert approval._tree_hash(folder) == seq.hexdigest()
    monkeypatch.setattr(approval, "_hash_cache", {})
    approval.seed_hashes({**hashes, folder / "missing": "unused"})
    with monkeypatch.context() as m:
        m.setattr(approval, "_digest", lambda p: pytest.fail(f"re-read {p}"))
        assert approval._tree_hash(folder) == seq.hexdigest()
    (folder / "z").write_text("changed")
    assert approval._tree_hash(folder) != seq.hexdigest()


def configure_local(path):
    raw = yaml.safe_load(path.read_text())
    raw["sandbox"] = {"backend": "local", "i_understand_local_backend_is_not_isolated": True}
    path.write_text(yaml.safe_dump(raw))
    return path


@pytest.fixture
def lazy_node(tmp_path, cloud, cohort):
    task = _split_task(tmp_path, name=TASK)
    upload(cloud, task, tmp_path / "data", ["score.py", "contract.yaml"])
    lazy = {}
    tasks = restore(tmp_path, lazy_test=lazy)
    cfg = Config.load(configure_local(c.write_config(tmp_path, tasks, "image", tmp_path / "blobs")))
    approval.approve(cfg)
    return cfg, lazy[TASK]


@pytest.mark.parametrize("batched", [False, True])
def test_failed_lazy_unseal_refuses_final_without_counting(lazy_node, cloud, monkeypatch, batched):
    cfg, load = lazy_node
    manifest, _ = cloud.manifest()
    shard = manifest["splits"]["test"][0]["object"]
    cloud.objects[shard] = cloud.objects[shard][:-1]
    worker = Worker(cfg, api=object(), prepare_split=lambda task, split: load(cfg))
    monkeypatch.setattr(worker.runner, "evaluate", lambda *a, **kw: pytest.fail("model ran"))
    monkeypatch.setattr(worker.runner, "predict_batch", lambda *a, **kw: pytest.fail("batch ran"))
    bundle = manifest_for(EXAMPLE_BUNDLE)
    for entry in bundle["files"]:
        with (EXAMPLE_BUNDLE / entry["path"]).open("rb") as src:
            worker.cache.put(entry["sha256"], entry["size"], src.read)
    member = ("final", TASK, "agent")
    job = dict(zip(("submission_id", "task", "submitter"), member), split="test", manifest=bundle)
    assert worker._take(job)
    assert worker.store.count_final(TASK) == 1
    if batched:
        worker._run_batch([member], {})
    else:
        worker._run(*member, {})
    assert shard in cloud.reads
    assert worker.store.count_final(TASK) == 0
    [(sid, result)] = worker.store.released_unposted()
    assert sid == "final" and result["error"]["code"] == "infra_error"
    assert not (worker.queue_dir / "final.json").exists()


def test_lazy_approval_rejects_drift_during_promotion(lazy_node, monkeypatch):
    cfg, load = lazy_node
    t = cfg.tasks[TASK]
    lock = approval.lock_path(cfg)
    before = lock.read_bytes()
    scorer = t.dir / "score.py"
    original = scorer.read_bytes()
    seed = approval.seed_hashes
    def drift(hashes):
        assert t.test_inputs_dir.exists()   # after the pre-promotion approval check
        scorer.write_bytes(original + b"\n# concurrent edit\n")
        seed(hashes)
    with monkeypatch.context() as m:
        m.setattr(approval, "seed_hashes", drift)
        with pytest.raises(ValueError, match="configuration changed"):
            load(cfg)
    assert lock.read_bytes() == before and not t.test_inputs_dir.exists()
    scorer.write_bytes(original)
    load(cfg)
    expected = json.loads(before)
    expected["tasks"][TASK]["test_inputs_dir"] = approval._tree_hash(t.test_inputs_dir)
    assert json.loads(lock.read_text()) == expected and approval.diff(cfg) == []


def test_sliced_selftest_collects_failure_names(lazy_node, monkeypatch):
    from bmb_eval import redteam, runner

    cfg, _ = lazy_node
    t = cfg.tasks[TASK]
    ids = [f"r{i}" for i in range(65)]
    pq.write_table(pa.table({"variant_id": ids, "sequence": ["ABC"] * 65}), t.inputs)
    pq.write_table(pa.table({"variant_id": ids, "fitness": range(65)}), t.answers)
    baseline = next(a for a in redteam.ATTACKS if a.name == "baseline")
    monkeypatch.setattr(redteam, "ATTACKS", [baseline])
    def failed_runner(cfg, *, send_alerts):
        assert len(pq.read_table(cfg.tasks[TASK].inputs)) == 64
        return SimpleNamespace(evaluate=lambda *a, **kw: {"status": "error", "error": {"code": "infra_error"}})
    monkeypatch.setattr(runner, "Runner", failed_runner)
    failures = []
    assert cli._selftest(cfg, TASK, verbose=True, failures=failures) == 1
    assert failures == ["baseline: infra_error"]


def test_worker_claim_materializes_test_and_refreshes_approval(tmp_path, cloud, monkeypatch):
    from bmb_eval import node

    td, dd = _split_task(tmp_path, name=TASK), tmp_path / "provider"
    rows = pd.DataFrame({"variant_id": [f"r{i}" for i in range(18)], "sequence": ["ABC"] * 18})
    for split, frame in (("validation", rows.iloc[:11]), ("test", rows.iloc[11:])):
        dest = dd / f"inputs_{split}"
        dest.mkdir(parents=True)
        frame.to_parquet(dest / "samples.parquet", index=False)
    rows.assign(fitness=range(18))[["variant_id", "fitness"]].to_parquet(dd / "answers.parquet", index=False)
    upload(cloud, td, dd, ["score.py", "contract.yaml"])
    root = tmp_path / "enclave"
    for k, v in {**ENV, "BMB_ROOT": str(root), "BMB_NODE_ID": "n", "BMB_BLOB_DIR": str(tmp_path / "blobs")}.items():
        monkeypatch.setenv(k, v)
    write_config = c.write_config
    monkeypatch.setattr(c, "write_config", lambda *a: configure_local(write_config(*a)))
    monkeypatch.setattr(c, "SealedState", lambda *a: SimpleNamespace(load=lambda p: False, save=lambda s: None))
    monkeypatch.setattr(c, "IDLE_EXIT_S", -1)
    monkeypatch.setattr(c, "STATUS", {})

    def selftest(cfg, task, verbose, failures):
        assert approval.diff(cfg) == []
        assert not cfg.tasks[TASK].test_inputs_dir.exists()
        assert all(not Path(n).name.startswith("test-") for n in cloud.reads)
        return 0
    monkeypatch.setattr(cli, "_selftest", selftest)

    def run_claims(cfg, *, prepare_split):
        w = Worker(cfg, api=object(), prepare_split=prepare_split)
        bundle = manifest_for(EXAMPLE_BUNDLE)
        for entry in bundle["files"]:
            with (EXAMPLE_BUNDLE / entry["path"]).open("rb") as src:
                w.cache.put(entry["sha256"], entry["size"], src.read)
        for index, split in enumerate(("validation", "test", "test")):
            sid = f"job{index}"
            assert w._take({"submission_id": sid, "submitter": "agent", "task": TASK,
                            "split": split, "manifest": bundle})
            cloud.reads.clear()
            w._run(sid, TASK, "agent", {})
            result, = w.store.db.execute("SELECT result FROM submissions WHERE id=?", (sid,)).fetchone()
            payload = json.loads(result)
            assert payload["status"] == "ok", payload
            assert payload["metrics"]["n"] == (11 if split == "validation" else 7)
            assert [Path(n).name for n in cloud.reads] == (["test-0000.shard"] if index == 1 else [])
            assert approval.diff(cfg) == []
        assert c.STATUS["unsealed_test"]["task"] == TASK
        w.step = lambda: False
        return w

    monkeypatch.setattr(node, "Worker", run_claims)
    c.cmd_confidential_node(None)


def test_selftest_slices_real_rows_files_and_composite_keys(tmp_path, monkeypatch):
    from bmb_eval import runner

    task = _split_task(tmp_path, name=TASK)
    contract = yaml.safe_load((task / "contract.yaml").read_text())
    contract["key"].append("plate")
    contract["inputs"].extend([{"name": "plate", "type": "int"}, {"name": "image", "type": "file"}])
    contract["answers"].append({"name": "plate", "type": "int"})
    (task / "contract.yaml").write_text(yaml.safe_dump(contract))
    data = tmp_path / "private"
    inputs = data / "inputs"
    (inputs / "tiles").mkdir(parents=True)
    for file in ("a", "b", "outside-slice"):
        (inputs / "tiles" / file).write_bytes(file.encode())
    image = ["tiles/a", "tiles/b"] * 32 + ["tiles/outside-slice"] * 436
    rows = pd.DataFrame({"variant_id": [f"r{i % 64}" for i in range(500)], "sequence": "AAA",
                         "plate": [i // 64 + (i % 2) for i in range(500)], "image": image})
    rows.to_parquet(inputs / "samples.parquet", index=False, row_group_size=13)
    rows.iloc[::-1].assign(fitness=0.5)[["variant_id", "plate", "fitness"]].to_parquet(
        data / "answers.parquet", index=False, row_group_size=17)
    node = {"hub": "unused", "secret": "unused", "node_id": "n"}
    cfg = Config.load(configure_local(c.write_config(tmp_path, {TASK: (task, data, node)}, "image",
                                                     tmp_path / "blobs")))
    original = cfg.tasks[TASK]
    observed = []
    real = runner.Runner

    def inspect(subset, *, send_alerts):
        binding = subset.tasks[TASK]
        observed.append(binding.inputs_dir.parent)
        assert binding.dir == original.dir and binding.answers_dir == original.answers_dir
        pd.testing.assert_frame_equal(pd.read_parquet(binding.inputs), rows.iloc[:64])
        expected_keys = set(rows.iloc[:64][contract["key"]].itertuples(index=False, name=None))
        answers = pd.read_parquet(binding.answers)
        assert len(answers) == 64 and set(answers[contract["key"]].itertuples(index=False, name=None)) == expected_keys
        assert binding.answers.parent == binding.inputs_dir.parent
        assert sorted(p.relative_to(binding.inputs_dir).as_posix() for p in binding.inputs_dir.rglob("*")
                      if p.is_file()) == ["samples.parquet", "tiles/a", "tiles/b"]
        assert (binding.inputs_dir / "tiles/a").samefile(inputs / "tiles/a")
        return real(subset, send_alerts=send_alerts)

    monkeypatch.setattr(runner, "Runner", inspect)
    assert cli._selftest(cfg, TASK, True) == 0
    assert len(observed) == 1 and not observed[0].exists()
    assert cfg.tasks[TASK] is original and pq.ParquetFile(original.inputs).metadata.num_rows == 500
    # Fail during a check: both temporary parquets and all links still disappear.
    def stop(*args, **kwargs):
        raise RuntimeError("stop")
    monkeypatch.setattr(runner, "Runner", stop)
    with pytest.raises(RuntimeError, match="stop"):
        cli._selftest(cfg, TASK, True)
    assert not list(cfg.state_dir.glob("selftest-*"))

    cfg.backend = "modal"
    def check_modal(used, task, verbose, first_row, failures):
        assert used is cfg and used.tasks[TASK] is original
        assert first_row == ["r0", "AAA", 0, "tiles/a"]
        return 0
    monkeypatch.setattr(cli, "_selftest_attacks", check_modal)
    assert cli._selftest(cfg, TASK, False) == 0


@pytest.mark.parametrize("layout", ["bare", "include", "partitioned_inputs", "partitioned_answers"])
def test_selftest_preserves_bindings_and_filters_dictionary_keys(tmp_path, monkeypatch, layout):
    task = _split_task(tmp_path, name=TASK)
    data = tmp_path / "private"
    inputs = data / "inputs"
    inputs.mkdir(parents=True)
    ids = pa.array(["sample"] * 64 + ["other"]).dictionary_encode()
    plates = pa.array([float("nan"), None, -0.0] + list(range(1, 63)), type=pa.float64())
    rows = pa.table({"variant_id": ids, "sequence": ["ABC"] * 65, "plate": plates})
    answers = pa.table({"variant_id": ids, "plate": plates, "fitness": list(range(65))})
    # First key alone matches this extra row, while the composite key doesn't.
    answers = pa.concat_tables([answers, pa.table({"variant_id": ids.slice(0, 1),
                               "plate": [99.0], "fitness": [99]})])
    samples = inputs / "samples.parquet"
    if layout == "partitioned_inputs":
        pq.write_to_dataset(rows, samples, partition_cols=["sequence"])
    else:
        pq.write_table(rows, samples)
    if layout == "partitioned_answers":
        pq.write_to_dataset(answers, data / "answers.parquet", partition_cols=["fitness"])
    else:
        pq.write_table(answers, data / "answers.parquet")
    node = {"hub": "unused", "secret": "unused", "node_id": "n"}
    cfg = Config.load(configure_local(c.write_config(tmp_path, {TASK: (task, data, node)}, "image",
                                                     tmp_path / "blobs")))
    t = cfg.tasks[TASK]
    t.contract.key.append("plate")
    if layout == "include":
        t.contract.data.include.append("events.parquet")
        pq.write_table(rows, inputs / "events.parquet")
    if layout == "bare":
        cfg.tasks[TASK] = t = replace(t, inputs_dir=None)

    def inspect(used, task, verbose, first_row, failures):
        binding = used.tasks[task]
        assert first_row == ["sample", "ABC"]
        if layout == "bare":
            assert binding.inputs_dir is None and binding.inputs != samples
            assert len(pq.read_table(binding.inputs)) == 64
            assert pq.read_table(binding.answers)["fitness"].to_pylist() == list(range(64))
        else:
            assert binding is t
            if layout == "include":
                assert (binding.inputs_dir / "events.parquet").is_file()
        return 0
    monkeypatch.setattr(cli, "_selftest_attacks", inspect)
    assert cli._selftest(cfg, TASK, False) == 0


@pytest.mark.parametrize("fmt", [None, 2, 3])
@pytest.mark.parametrize(("env", "seconds"), [(None, 2700), ("120", 120), ("0", 2700),
                                                ("-2", 2700), ("invalid", 2700)])
def test_streaming_idle_window(monkeypatch, fmt, env, seconds):
    monkeypatch.delenv("BMB_STREAM_IDLE_EXIT_S", raising=False)
    if env is not None:
        monkeypatch.setenv("BMB_STREAM_IDLE_EXIT_S", env)
    conf = {"image": "test", "bundle_format": fmt, "workload_sa": "example"}
    body = launcher.instance_body("test", "zone", "SPOT", "project", conf, {"BMB_IDLE_EXIT_S": "999"})
    meta = {x["key"]: x["value"] for x in body["metadata"]["items"]}
    assert meta["tee-mount"].endswith(str(launcher.STREAM_TMPFS_BYTES if fmt else launcher.TMPFS_BYTES))
    assert meta.get("tee-env-BMB_IDLE_EXIT_S") == (str(seconds) if fmt else None)


def test_hub_publish_and_atlas_verify_format_three(tmp_path, monkeypatch):
    state = tmp_path / "hub"
    task = _split_task(tmp_path, name=TASK)
    store = hub.HubStore(state)
    store.add_enrollment(task)
    provenance = tmp_path / "provenance.json"
    provenance.write_text(json.dumps({"fixture": True}))
    argv = ["--state", str(state), "confidential-image", "r/p@sha256:" + "f" * 64, "--bundle-format", "3",
            "--provenance", str(provenance), "--workload-sa", "sim",
            "--source", "https://github.com/dryingpaint/biomodelbench-private-eval@" + "a" * 40]
    with pytest.raises(SystemExit, match="requires --stream-bundles"):
        hub.main(argv)
    hub.main(argv + ["--stream-bundles", "--for-task", TASK, "--upload-only"])
    conf = store.setting("sealed_pilot:" + TASK)
    assert conf["bundle_format"] == 3 and store.setting("confidential") is None
    verifier = tmp_path / "app/deploy/confidential/verify-image.sh"
    verifier.parent.mkdir(parents=True)
    verifier.write_text("__PILOT_QUERY__")
    pkg = {"task": TASK, "files": {"contract.yaml": "fixture", "prepare_atlas.py": "# fixture"}}
    monkeypatch.setattr(atlas_intake, "APPROVED", {tuple(sha(v.encode()) for v in pkg["files"].values())})
    calls = []
    def verify(args, *, check, env):
        assert args[0] == "sh" and Path(args[1]).read_text() == "?task=demo"
        assert check and env["BMB_EXPECT_DIGEST"] == conf["digest"]
        calls.append(True)
    monkeypatch.setattr(atlas_intake.subprocess, "run", verify)
    with ExitStack() as stack:
        atlas_intake.verify_release(tmp_path, "https://eval.biomodelbench.org", pkg, conf, "provider", stack)
    assert calls == [True]


@pytest.mark.parametrize("damage", ["empty", "malformed", "header", "footer", "wrong_rows", "wrong_columns"])
def test_prepared_table_metadata_checked(tmp_path, damage):
    table = tmp_path / "answers.parquet"
    if damage in ("empty", "malformed"):
        table.write_bytes(b"" if damage == "empty" else b"invalid PAR1")
    else:
        pq.write_table(pa.table({"a": [1]}), table)
        if damage == "header":
            table.write_bytes(b"oops" + table.read_bytes()[4:])
        if damage == "footer":
            table.write_bytes(table.read_bytes()[:-8] + b"\xff" * 4 + b"PAR1")
    rows = 2 if damage == "wrong_rows" else 1
    col = "b" if damage == "wrong_columns" else "a"
    with pytest.raises((ValueError, OSError)):
        ss.prepared_stamps(tmp_path, [(table, rows, [SimpleNamespace(name=col)])])


@pytest.mark.parametrize("over_limit", [False, True, "answers.parquet",
                                        "inputs_validation/samples.parquet", "inputs_test/samples.parquet"])
def test_provider_connect_uses_bounded_v3_scratch(tmp_path, cloud, monkeypatch, over_limit):
    from bmb_eval import node

    task = _split_task(tmp_path, name=TASK)
    source = tmp_path / "samples.csv"
    pd.DataFrame({"variant_id": [f"r{i}" for i in range(50)], "sequence": "AAA",
                  "fitness": range(50)}).to_csv(source, index=False)
    files = {p.name: p.read_text() for p in (task / "score.py", task / "contract.yaml")}
    notifications, reports = [], []
    def request(method, path, body=None):
        if method == "GET":
            assert path == "/v1/confidential?task=demo"
            return {"bundle_format": 3, "pilot_task": TASK, "workload_sa": "fake", "digest": "approved"}
        assert not over_limit, "no activation or notify for a rejected inventory"
        if path.startswith("/v1/enroll/"):
            assert body["isolated"]
            return {"node_id": "n", "secret": "fake"}
        assert path == "/v1/node/confidential" and cloud.uploads[-1][0] == MANIFEST
        notifications.append(body)
    api = SimpleNamespace(enrollment=lambda _: {"task": TASK, "files": files}, _req=request,
                          report_setup=lambda *args: reports.append(args[1:]))
    monkeypatch.setattr(node, "HubAPI", lambda *args: api)
    monkeypatch.setattr(c, "check_gcloud", lambda _: None)
    monkeypatch.setattr(c, "_enable_provider_apis", lambda _: None)
    monkeypatch.setattr(c, "_exists", lambda *a, **kw: False)
    monkeypatch.setattr(c, "setup_provider_cloud", lambda *a, **kw: ENV)
    monkeypatch.setattr(c, "_gcloud", cloud.gcloud)
    size_of = c.progress.size_of
    monkeypatch.setattr(c.progress, "size_of", lambda p: 57 << 30 if p.name == "answers.parquet" else size_of(p))
    monkeypatch.setattr(c.shutil, "disk_usage", lambda _: SimpleNamespace(free=2 << 30))
    cmd = ["connect-confidential", "https://example.invalid/c/ABCD-EFGH-IJKL", "--project", "project",
           "--dir", str(tmp_path / "provider"), "--data", str(source), "--require-streaming", "--yes"]
    if over_limit:
        if over_limit is True:
            monkeypatch.setattr(ss, "MAX_FILES", 1)
        else:
            inventory = ss.upload_inventory
            def interrupted(task, data, files):
                (data / over_limit).rename(tmp_path / "missing")
                return inventory(task, data, files)
            monkeypatch.setattr(ss, "upload_inventory", interrupted)
        monkeypatch.setattr(c, "setup_provider_cloud", lambda *a, **kw: pytest.fail("cloud setup"))
        monkeypatch.setattr(c, "_enable_provider_apis", lambda _: pytest.fail("API enable"))
        with pytest.raises(SystemExit, match="inventory"):
            cli.main(cmd)
        assert not notifications and not cloud.keys and not cloud.uploads
        assert reports == [("data_check", "data_problem", "")]
        return
    cli.main(cmd)
    assert notifications == [{**ENV, "digest": "approved"}]
    assert cloud.manifest()[0]["has_test_split"]


@pytest.mark.parametrize("large", [True, False])
@pytest.mark.parametrize("fault", ["none", "validation_only", "test_only",
                                   "missing_validation", "empty_test", "empty_source", "extra",
                                   "wrong_package", "prior6", "prior7", "changed_hub", "stale",
                                   "bad_activation", "lost_activation", "rotated", "node_changed",
                                   "empty_ack", "false_ack", "lost_ack", "fake_ack", "stale_after_ack",
                                   "changed_after_ack", "raced_publication", "setup_error",
                                   "drift_approval", "drift_activate", "drift_setup", "drift_created"])
def test_enable_prepared_link_checks(tmp_path, cloud, monkeypatch, large, fault, capsys):
    from bmb_eval import enable_publication, enable_shared, large_prepare, node, prepare

    task = enable_shared.TASK
    split = ["validation", "test"] if "_only" not in fault else [fault.split("_")[0]] * 2
    d = _split_task(tmp_path, name=task)
    contract = yaml.safe_load((d / "contract.yaml").read_text())
    contract["data"] = {"samples": "table.parquet"}
    contract["inputs"][1] = {"name": "image", "type": "file"}
    contract["answers"].append({"name": "partition", "type": "string"})
    contract["split"] = {"by_column": "partition"}
    source = tmp_path / "synthetic"
    source.mkdir()
    (source / "shared.bin").write_bytes(b"" if fault == "empty_source" else b"synthetic")
    pd.DataFrame({"variant_id": ["a", "b"], "image": "shared.bin", "partition": split,
                  "fitness": [0.5, 0.6]}).to_parquet(source / "table.parquet", index=False)
    calls, notifications = [], []
    node_id, secret = "node_0123456789ab", "bmbn_" + "A" * 43
    home = tmp_path / "provider"
    journal = home / "provider.json"
    def change_node():
        record = json.loads(journal.read_text())
        record["node_id"] = "node_abcdef012345"
        journal.write_text(json.dumps(record, indent=2))
    def request(method, path, body=None, *, strict_ack=False):
        if method == "GET":
            return dict(pilot_task=task, bundle_format=3, upload_only=True,
                        workload_sa="fake", digest="approved")
        assert strict_ack and (home / enable_publication.PENDING).exists()
        calls.append(path)
        if path.startswith("/v1/enroll/"):
            if fault == "drift_activate":
                journal.write_text("{}")
            if fault == "lost_activation":
                raise node.HubError(f"private: {path} {secret}")
            if fault == "bad_activation":
                return {"node_id": node_id, "task": task}
            reply = {"node_id": node_id, "task": task}
            if not replace or fault == "rotated":
                reply["secret"] = secret
            return reply
        assert path == "/v1/node/confidential"
        notifications.append(True)
        if fault == "changed_after_ack":
            change_node()
        if fault == "lost_ack":
            raise node.HubError(f"private: ABCD-EFGH-IJKL {secret}")
        return {"empty_ack": None, "false_ack": {"ok": False},
                "fake_ack": {"ok": 1}}.get(fault, {"ok": True})
    pkg = {"task": task, "version": 7, "files": {"contract.yaml": yaml.safe_dump(contract)}}
    canonical = json.dumps(pkg["files"], sort_keys=True, separators=(",", ":")).encode()
    monkeypatch.setattr(enable_shared, "V7_PACKAGE_SHA256", sha(canonical))
    if fault == "wrong_package":
        pkg["files"]["score.py"] = "# changed"
    api = SimpleNamespace(enrollment=lambda _: pkg, _req=request, report_setup=lambda *a: None)
    ns = sha(b"bmb-stream:ABCD-EFGH-IJKL")[:16]
    bucket = "gs://project-bmb-s-" + ns
    replace = fault in ("prior6", "prior7", "changed_hub", "stale", "rotated",
                        "false_ack", "lost_ack", "node_changed", "raced_publication")
    if replace:
        home.mkdir()
        prior = {"hub": "https://wrong.invalid" if fault == "changed_hub" else "https://example.invalid",
                 "node_id": node_id, "secret": secret, "project": "project", "region": c.LOCATION,
                 "tasks": {task: {"code": "ABCD-EFGH-IJKL", "version": 6 if fault == "prior6" else 7}},
                 "stream_created": {task: ["ring", "key", "bucket", "pool"]},
                 "stream_resources": {task: {"project": "project", "region": c.LOCATION, "namespace": ns}}}
        journal.write_text(json.dumps(prior))
    commits = []
    observations = []
    def store(project, *args):
        assert project == "project"
        if args[0] == "cp":
            assert args[2] == f"{bucket}/bmb/{task}{ss.MANIFEST_SUFFIX}"
            assert args[3] == f"--if-generation-match={16 if replace else 0}"
            commits.append(args[4].removeprefix("--content-md5="))
            if fault == "node_changed":
                change_node()
            if fault == "raced_publication":
                raise SystemExit(enable_publication.STOP)
        elif commits:
            if fault == "stale_after_ack" and notifications:
                return f"18\t{commits[0]}\n".encode()
            return f"17\t{commits[0]}\n".encode()
        else:
            assert replace
            observations.append(True)
            generation = 17 if fault == "stale" and len(observations) > 1 else 16
            return f"{generation}\t1B2M2Y8AsgTpgAmY7PhCfg==\n".encode()
    monkeypatch.setattr(enable_publication, "_storage", store)
    monkeypatch.setattr(node, "HubAPI", lambda *a: api)
    def approve(prompt):
        if fault == "drift_approval" and "encrypt and upload" in prompt:
            journal.write_text("{}")
        return "yes"
    monkeypatch.setattr(cli, "_ask", approve)
    monkeypatch.setattr(c, "check_gcloud", lambda _: None)
    monkeypatch.setattr(c, "_enable_provider_apis", lambda _: None)
    monkeypatch.setattr(c, "_exists", lambda *a, **kw: False)
    def setup(*a, **kw):
        if fault == "setup_error":
            raise c.GcloudError("constraints/gcp.resourceLocations")
        if not replace:
            for name in ("ring", "key", "bucket", "pool"):
                if fault == "drift_created" and name == "key":
                    journal.write_text("{}")
                kw["record_created"](name)
        if fault == "drift_setup":
            journal.write_text("{}")
        return dict(ENV, BUCKET=bucket)
    monkeypatch.setattr(c, "setup_provider_cloud", setup)
    monkeypatch.setattr(c, "_gcloud", cloud.gcloud)
    if not large:
        monkeypatch.setattr(large_prepare, "supported", lambda *a: False)
    module, attr = (large_prepare, "prepare_split") if large else (prepare, "apply_split")
    original = getattr(module, attr)
    def stage(*a, **kw):
        val, test, nv, nt = original(*a, **kw)
        if fault == "missing_validation":
            (val / "files/shared.bin").rename(tmp_path / "missing")
        if fault == "empty_test":
            (test / "files/shared.bin").write_bytes(b"")
        if fault == "extra":
            (val / "files/undeclared.bin").write_bytes(b"unlisted")
        return val, test, nv, nt
    monkeypatch.setattr(module, attr, stage)
    cmd = ["connect-confidential", "https://example.invalid/c/ABCD-EFGH-IJKL", "--project", "project",
           "--dir", str(tmp_path / "provider"), "--data", str(source), "--require-streaming"]
    if fault in ("none", "prior6", "prior7"):
        cli.main(cmd)
        assert calls[-1] == "/v1/node/confidential" and cloud.uploads and len(commits) == 1
        record = json.loads(journal.read_text())
        assert record["node_id"] == node_id and record["tasks"][task]["version"] == 7
        assert not (home / enable_publication.PENDING).exists()
        assert json.loads((home / "enable-v7-17.confirmed").read_text()) == {
            "previous_generation": 16 if replace else 0}
    elif fault == "drift_approval":
        with pytest.raises(SystemExit, match="Do not retry"):
            cli.main(cmd)
        assert not calls and not commits and journal.read_text() == "{}"
    elif fault in ("bad_activation", "lost_activation", "rotated", "empty_ack", "false_ack", "lost_ack",
                   "setup_error", "drift_activate", "drift_created", "drift_setup",
                   "fake_ack", "node_changed", "changed_after_ack", "stale_after_ack", "raced_publication"):
        with pytest.raises(SystemExit, match="Do not retry") as failed:
            cli.main(cmd)
        captured = capsys.readouterr()
        printed = str(failed.value) + captured.out + captured.err
        assert all(s not in printed for s in (secret, "ABCD-EFGH-IJKL", "Upload registered"))
        assert json.loads((home / enable_publication.PENDING).read_text()) == {
            "previous_generation": 16 if replace else 0}
        assert not (home / "enable-v7-17.confirmed").exists()
        assert len(commits) == int(fault not in ("bad_activation", "lost_activation", "rotated",
                                                  "setup_error", "drift_activate", "drift_created", "drift_setup"))
        if fault.startswith("drift_"):
            assert journal.read_text() == "{}"
        assert len(notifications) == int(bool(commits) and fault not in ("node_changed", "raced_publication"))
        # Even an explicit re-entry with the same command must stop before the first request.
        monkeypatch.setattr(node, "HubAPI", lambda *a: pytest.fail("unexpected re-entry"))
        with pytest.raises(SystemExit, match="Do not retry"):
            cli.main(cmd)
    else:
        with pytest.raises(SystemExit, match="inventory|Fix it|Unrecognized Enable|mismatch|Do not retry"):
            cli.main(cmd)
        assert not cloud.keys and not cloud.uploads and not calls and not commits


def test_lazy_verification_failure_can_retry(tmp_path, cloud, cohort):
    lazy = {}
    _, data, _ = restore(tmp_path, lazy_test=lazy)[TASK]
    manifest, _ = cloud.manifest()
    obj = manifest["splits"]["test"][0]["object"]
    original = cloud.objects[obj]
    cloud.objects[obj] = original[:-1]
    with pytest.raises(ValueError):
        lazy[TASK]()
    assert not (data / "inputs_test").exists()
    assert sorted(p.name for p in (tmp_path / "restore").iterdir()) == ["private", "tasks"]
    cloud.objects[obj] = original
    lazy[TASK]()
    assert (data / "inputs_test/samples.parquet").read_bytes() == b"held out"


@pytest.mark.parametrize("rel", ["/task/abs", "task/../x", r"task/ref\file", "task//x"])
def test_reject_unsafe_manifest_path(tmp_path, cloud, cohort, rel):
    manifest, dek = cloud.manifest()
    manifest["files"]["meta"][0]["path"] = rel
    with pytest.raises(ValueError, match="unsafe"):
        ss.extract_splits(cloud, manifest, dek, ("meta",), tmp_path / "stage/t", tmp_path / "stage/d")


def test_reject_symlink_in_provider_data(tmp_path, cloud, cohort):
    committed = cloud.objects[MANIFEST]
    (tmp_path / "data/inputs_test/link").symlink_to(tmp_path / "task")
    with pytest.raises(ValueError, match="symlink"):
        upload(cloud, tmp_path / "task", tmp_path / "data", ["score.py"])
    assert cloud.objects[MANIFEST] == committed


def test_bounded_scratch_during_concurrent_uploads(tmp_path, cloud, monkeypatch):
    import threading

    task, data = tmp_path / "task", tmp_path / "data"
    task.mkdir()
    data.mkdir()
    (task / "score.py").touch()
    (data / "answers.parquet").write_bytes(os.urandom(30 * ss.SHARD_RAW_LIMIT))
    original = cloud.gcloud
    barrier = threading.Barrier(3)
    observed = []
    def inspect(*args, **kw):
        if args[0] == "storage" and args[2].endswith(".shard"):
            p = Path(args[2])
            if p.name in ("meta-0000.shard", "ans-0000.shard", "ans-0001.shard"):
                barrier.wait(timeout=5)
            observed.append(len(list(p.parent.glob("*.shard"))))
        original(*args, **kw)
    ss.upload_shards("project", "key", "gs://example", task, data, {"task": TASK},
                     ["score.py"], inspect, workers=3)
    assert max(observed) == 3 and len(observed) > 30


def test_legacy_dek_uses_stdin(tmp_path, cloud, monkeypatch):
    monkeypatch.setattr(c, "_gcloud", cloud.gcloud)
    c.upload_sealed("project", "key", ENV["BUCKET"], TASK, b"legacy bundle")
    wrapped = cloud.objects["bmb/demo.dek.enc"]
    assert c.decrypt(cloud.keys[wrapped], cloud.objects["bmb/demo.tar.enc"], TASK) == b"legacy bundle"


def test_tmpfs_check_uses_mount_boundaries_and_escaped_paths(monkeypatch):
    mounts = ("root / ext4 rw 0 0\n"
              "tmpfs /run/tmp tmpfs rw 0 0\n"
              "disk /run/tmp/private\\040data ext4 rw 0 0\n")
    monkeypatch.setattr(Path, "read_text", lambda self: mounts)
    assert c._is_tmpfs(Path("/run/tmp/bmb/task"))
    assert not c._is_tmpfs(Path("/run/tmp-other/bmb"))
    assert not c._is_tmpfs(Path("/run/tmp/private data/bmb"))


@pytest.mark.parametrize("damage", ["version", "task", "node", "split", "object", "index", "has-test"])
def test_reject_inconsistent_authenticated_manifest(tmp_path, cloud, cohort, damage):
    manifest, dek = cloud.manifest()
    if damage == "version":
        manifest["version"] = 2
    elif damage == "task":
        manifest["task"] = "other"
    elif damage == "node":
        manifest["node"]["task"] = "other"
    elif damage == "split":
        del manifest["files"]["val"]
    elif damage == "object":
        manifest["splits"]["val"][0]["object"] = manifest["splits"]["test"][0]["object"]
    elif damage == "index":
        manifest["splits"]["meta"][0]["index"] = 1
    else:
        manifest["has_test_split"] = False
    wrapped, = cloud.keys
    cloud.objects[MANIFEST] = (ss.MAGIC + struct.pack(">I", len(wrapped)) + wrapped
                               + ss._seal(json.dumps(manifest).encode(), ss.MAGIC + b"manifest:demo", dek))
    cloud.reads.clear()
    with pytest.raises(ValueError):
        restore(tmp_path, lazy_test={})
    assert cloud.reads == [MANIFEST]


@pytest.mark.parametrize("how", ["truncated", "oversize-key", "oversize-json"])
def test_manifest_wire_limits(cloud, cohort, how, monkeypatch):
    if how == "truncated":
        cloud.objects[MANIFEST] = ss.MAGIC + b"\0"
    elif how == "oversize-key":
        cloud.objects[MANIFEST] = ss.MAGIC + struct.pack(">I", ss.MAX_WRAPPED + 1)
    else:
        monkeypatch.setattr(ss, "MAX_MANIFEST", 8)
    with pytest.raises(ValueError):
        cloud.manifest()


def test_eager_staging_failure_preserves_both_destinations(tmp_path, cloud, cohort, monkeypatch):
    original = ss._read_shard

    def unexpected_file(*args):
        # The caller owns staging. Fail closed even if an extra file appears there.
        root = tmp_path / "restore"
        stage, = root.iterdir()
        (stage / "task/extra").touch()
        return original(*args)

    monkeypatch.setattr(ss, "_read_shard", unexpected_file)
    with pytest.raises(ValueError, match="unexpected file"):
        restore(tmp_path)
    assert not list((tmp_path / "restore").iterdir())


def test_lazy_load_uses_original_manifest_after_replacement(tmp_path, cloud, cohort):
    lazy = {}
    _, data, _ = restore(tmp_path, lazy_test=lazy)[TASK]
    (tmp_path / "data/inputs_test/samples.parquet").write_bytes(b"new upload")
    upload(cloud, tmp_path / "task", tmp_path / "data", ["score.py"])
    cloud.reads.clear()
    lazy[TASK]()
    assert (data / "inputs_test/samples.parquet").read_bytes() == b"held out"
    assert MANIFEST not in cloud.reads
