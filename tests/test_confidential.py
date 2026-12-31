"""Confidential mode: sealing on the provider side, unsealing in the sealed node.

Google Cloud (KMS, Storage, attestation) is replaced by in-memory fakes; the
sealed bundle, the node it configures and the scores it produces are real.
"""
from __future__ import annotations

import io
import json
import os
import tarfile

import pytest
import yaml

from bmb_eval import cli, confidential as conf
from bmb_eval.client import Client
from bmb_eval.config import Config
from bmb_eval.contract import Limits
from bmb_eval.node import Worker
from bmb_eval.sandbox import BwrapSandbox, Mount

from test_node import EXAMPLE_BUNDLE, _split_task, hub, provider_files  # noqa: F401 (fixtures)

DIGEST = "sha256:" + "ab" * 32
WORKLOAD_SA = "wl@p.iam.gserviceaccount.com"


def test_seal_round_trip_and_tamper():
    dek = bytes(32)
    blob = conf.encrypt(dek, b"secret rows", aad="task_a")
    assert conf.decrypt(dek, blob, aad="task_a") == b"secret rows"
    with pytest.raises(Exception):
        conf.decrypt(dek, blob, aad="task_b")          # bound to its task
    with pytest.raises(Exception):
        conf.decrypt(dek, blob[:-1] + bytes([blob[-1] ^ 1]), aad="task_a")


@pytest.mark.parametrize("name", ["../escape", "/abs", "other/x"])
def test_unpack_rejects_unsafe_members(tmp_path, name):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        ti = tarfile.TarInfo(name)
        ti.size = 1
        tar.addfile(ti, io.BytesIO(b"x"))
    with pytest.raises(ValueError):
        conf.unpack(buf.getvalue(), tmp_path / "t", tmp_path / "d")


@pytest.mark.parametrize("stream", [False, True])
def test_pack_stores_a_file_shared_by_both_halves_as_two_files(tmp_path, stream):
    """prepare hard-links pass-through files (data.include) into the validation and the test
    half. tar would store the second as a link, and the sealed node refuses links."""
    task, data = tmp_path / "task", tmp_path / "data"
    task.mkdir()
    (task / "contract.yaml").write_text("id: t\n")
    (task / "unlisted.txt").write_text("not in the streaming manifest")
    for half in ("inputs_validation", "inputs_test"):
        (data / half / "structures").mkdir(parents=True)
    validation = "inputs_validation/structures/a.pdb"
    test = "inputs_test/structures/a.pdb"
    (data / validation).write_text("ATOM")
    os.link(data / validation, data / test)
    if stream:
        from bmb_eval.sealed_stream import MAGIC
        out, key = io.BytesIO(), os.urandom(32)
        conf.pack_stream(out, task, data, {"task": "t"}, key, b"wrap", ["contract.yaml"])
        out.seek(len(MAGIC))
        node = conf.unpack_stream(out, "t", lambda _: key, tmp_path / "t", tmp_path / "d")
    else:
        node = conf.unpack(conf.pack(task, data, {"task": "t"}), tmp_path / "t", tmp_path / "d")
    assert node == {"task": "t"}
    assert (tmp_path / "t" / "contract.yaml").read_text() == "id: t\n"
    assert (tmp_path / "t" / "unlisted.txt").exists() == (not stream)
    restored = tmp_path / "d"
    assert not (restored / validation).samefile(restored / test)
    for path in (validation, test):
        assert (restored / path).read_text() == "ATOM"


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("link", [
    "task/code", "task/code/score.py", "data/inputs", "data/inputs/nested",
    "data/inputs/nested/file", "data/answers.parquet",
])
def test_pack_rejects_links(tmp_path, stream, link):
    task, data = tmp_path / "task", tmp_path / "data"
    task.mkdir()
    data.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "score.py").write_text("not approved")
    path = tmp_path / link
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.name in ("score.py", "file"):
        path.symlink_to(outside / "score.py")
    elif path.name == "answers.parquet":
        path.symlink_to(outside / "missing")
    else:
        path.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="link"):
        if stream:
            files = ["code/score.py"] if link.startswith("task/") else []
            conf.pack_stream(io.BytesIO(), task, data, {"task": "t"},
                             os.urandom(32), b"wrap", files)
        else:
            conf.pack(task, data, {"task": "t"})


def test_attestation_rule_trusting_the_release_key():
    key = "ECDSA_P256_SHA256:" + "ab" * 32
    rule = conf.attestation_condition(DIGEST, WORKLOAD_SA, gpu_preview=False, signing_key=key)
    assert f"assertion.submods.container.image_digest == '{DIGEST}' ||" in rule
    assert f"['{key}'].exists(k, k in assertion.submods.container.image_signatures.map(" in rule
    for part in ("CONFIDENTIAL_SPACE", "'STABLE'", "disabled-since-boot", "wl@p"):
        assert part in rule                                   # the rest is unchanged
    assert "image_signatures" not in conf.attestation_condition(DIGEST, WORKLOAD_SA, gpu_preview=False)


def test_release_key_is_trusted_only_on_request():
    from types import SimpleNamespace as NS
    c = {"signing_key": "ECDSA_P256_SHA256:" + "ab" * 32}
    assert not conf.trusts_release_key(NS(auto_update=False, pin_version=False), c, False)
    assert not conf.trusts_release_key(NS(auto_update=False, pin_version=True), c, False)
    assert conf.trusts_release_key(NS(auto_update=True, pin_version=False), c, False)
    assert not conf.trusts_release_key(NS(auto_update=True, pin_version=False), c, True)    # isolated pilot
    assert not conf.trusts_release_key(NS(auto_update=True, pin_version=False), {}, False)  # no key published
    with pytest.raises(SystemExit):
        conf.trusts_release_key(NS(auto_update=True, pin_version=True), c, False)


def test_each_provider_gets_an_image_its_rule_accepts(tmp_path):
    from bmb_eval import sealed_launcher as L
    from bmb_eval.hub import HubStore
    store = HubStore(tmp_path)
    key = "ECDSA_P256_SHA256:" + "ab" * 32
    old = {"image": "r@sha256:" + "11" * 32, "digest": "sha256:" + "11" * 32}
    new = {"image": "r@sha256:" + "22" * 32, "digest": "sha256:" + "22" * 32, "signing_key": key}
    store.set_setting("confidential_image:" + old["digest"], old)
    store.set_setting("confidential_image:" + new["digest"], new)
    store.set_setting("confidential", new)
    pinned = {"digest": old["digest"]}
    trusting = {"digest": old["digest"], "signing_key": key}
    assert L.default_image(store, pinned) == old              # pinned a digest: keeps its version
    assert L.default_image(store, trusting) == new            # trusts the key: the new release
    assert L.default_image(store, {"digest": new["digest"]}) == new
    other = {"digest": old["digest"], "signing_key": "ECDSA_P256_SHA256:" + "cd" * 32}
    assert L.default_image(store, other) == old               # a different key: not this release


def test_attestation_rule():
    rule = conf.attestation_condition(DIGEST, "wl@p.iam.gserviceaccount.com", gpu_preview=False)
    for part in ("CONFIDENTIAL_SPACE", "'STABLE'", "disabled-since-boot", DIGEST, "wl@p.iam"):
        assert part in rule
    assert "EXPERIMENTAL" not in rule
    gpu = conf.attestation_condition(DIGEST, WORKLOAD_SA, gpu_preview=True)
    attrs = "assertion.submods.confidential_space.support_attributes"
    assert f"('STABLE' in {attrs} || 'EXPERIMENTAL' in {attrs}) && assertion.submods.nvidia_gpu.cc_mode == 'ON'" in gpu


@pytest.mark.parametrize("field,value", [
    ("workload_sa", "wl@p"), ("workload_sa", "wl'@p.example"), ("workload_sa", "wl@p.example\n"),
    ("workload_sa", r"wl\x@p.example"), ("workload_sa", "wl @p.example"),
    ("digest", "sha256:abcd"), ("digest", DIGEST + "'"), ("digest", DIGEST.upper()),
    ("signing_key", "ECDSA_P256_SHA256:" + "f" * 63 + "'"),
])
def test_cloud_setup_validates_attestation_before_changes(monkeypatch, field, value):
    monkeypatch.setattr(conf, "_gcloud", lambda *a, **kw: pytest.fail("cloud setup started"))
    args = {"workload_sa": WORKLOAD_SA, "digest": DIGEST, field: value}
    with pytest.raises(ValueError, match="invalid attestation"):
        conf.setup_provider_cloud("test", gpu_preview=True, **args)


def test_bwrap_sandbox_command(tmp_path):
    (tmp_path / "bundle").mkdir()
    cmd = BwrapSandbox().cmd(entry="predict", mounts=[Mount("BMB_BUNDLE", tmp_path / "bundle", "/bundle")],
                             env={}, limits=Limits(), gpus=0)
    assert "--unshare-net" in cmd and "--clearenv" in cmd
    assert ["--setenv", "TORCH_DISABLE_NATIVE_JIT", "1"] == cmd[cmd.index("TORCH_DISABLE_NATIVE_JIT") - 1:
                                                                cmd.index("TORCH_DISABLE_NATIVE_JIT") + 2]
    assert ["--ro-bind", str((tmp_path / "bundle").resolve()), "/bundle"] == cmd[cmd.index("/bundle") - 2:
                                                                               cmd.index("/bundle") + 1]
    assert not any("nvidia" in c for c in cmd)
    assert "/" not in [cmd[i + 1] for i, c in enumerate(cmd) if c == "--ro-bind"]   # never the whole root
    assert ["--ro-bind", "/proc", "/proc"] == cmd[cmd.index("/proc") - 1:cmd.index("/proc") + 2]
    gpu = BwrapSandbox().cmd(entry="predict", mounts=[], env={}, limits=Limits(), gpus=1)
    # CUDA's confidential-computing mode needs a writable /proc (cuInit 304 otherwise)
    assert ["--bind", "/proc", "/proc"] == gpu[gpu.index("/proc") - 1:gpu.index("/proc") + 2]


def test_gpu_stage_memory_is_watched(tmp_path):
    from bmb_eval.sandbox import sandbox_anon_bytes
    for pid, uid, anon in (("1", 0, 900000), ("2", 65534, 300000), ("3", 65534, 400000)):
        (tmp_path / pid).mkdir()
        (tmp_path / pid / "status").write_text(f"Name:\tpython3\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n"
                                               f"RssAnon:\t{anon} kB\nRssFile:\t999999 kB\n")
    (tmp_path / "4").mkdir()
    (tmp_path / "4" / "status").write_text("Name:\tkthreadd\nUid:\t65534\n")   # kernel thread: no Rss
    assert sandbox_anon_bytes(tmp_path) == 700000 << 10


def test_sealed_node_end_to_end(hub, provider_files, tmp_path, monkeypatch):  # noqa: F811
    """Provider seals (fake cloud) -> sealed node unseals -> agent gets a score."""
    store, url = hub
    data, _ = provider_files
    store.set_setting("confidential", {"image": f"r/sealed@{DIGEST}", "digest": DIGEST,
                                       "workload_sa": "wl@p", "hardware": "test"})
    task_dir = _split_task(tmp_path, name="sealed")
    (task_dir / "refs").mkdir()
    (task_dir / "refs" / "table.bin").write_bytes(bytes(range(256)))     # a subfolder, binary
    code, _ = store.add_enrollment(task_dir)
    uploaded = {}
    monkeypatch.setattr(conf, "check_gcloud", lambda project=None: None)
    monkeypatch.setattr(conf, "setup_provider_cloud", lambda project, digest, sa, gpu, region=None: {
        "PROVIDER_PROJECT_NUMBER": "1", "POOL": "bmb-eval", "PROVIDER_ID": "attestation",
        "KEY": "k", "BUCKET": "gs://b"})
    monkeypatch.setattr(conf, "upload_sealed",
                        lambda project, key, bucket, task, plaintext: uploaded.update({task: plaintext}))
    cli.main(["connect-confidential", f"{url}/c/{code}", "--data", str(data), "--project", "p",
              "--dir", str(tmp_path / "provider"), "--yes"])
    assert set(uploaded) == {"sealed"}
    with tarfile.open(fileobj=io.BytesIO(uploaded["sealed"])) as tar:
        names = tar.getnames()
    assert "node.json" in names and "task/score.py" in names and "task/refs/table.bin" in names
    assert "data/inputs_test/samples.parquet" in names and not any("split.json" in n for n in names)
    node_id = store.q("SELECT id FROM nodes", one=True)[0]
    assert json.loads(store.q("SELECT confidential FROM nodes WHERE id=?", (node_id,), one=True)[0])["BUCKET"] == "gs://b"

    # The sealed node: unseal into its memory folder and serve (local sandbox stands in for bwrap).
    root = tmp_path / "sealed_root"
    node = conf.unpack(uploaded["sealed"], root / "tasks" / "sealed", root / "private" / "sealed")
    assert (root / "tasks" / "sealed" / "refs" / "table.bin").read_bytes() == bytes(range(256))
    cfg_path = conf.write_config(root, {"sealed": (root / "tasks" / "sealed", root / "private" / "sealed",
                                                   node)}, "test", tmp_path / "blobs")
    raw = yaml.safe_load(cfg_path.read_text())
    assert raw["sandbox"]["backend"] == "bwrap" and raw["hub"]["url"] == url
    raw["sandbox"] = {"backend": "local", "i_understand_local_backend_is_not_isolated": True}
    cfg_path.write_text(yaml.safe_dump(raw))
    cfg = Config.load(cfg_path)
    from bmb_eval import approval
    approval.approve(cfg)
    agent = Client(url, store.add_agent("agent-sealed"))
    sid = agent.submit_async("sealed", EXAMPLE_BUNDLE)["submission_id"]
    Worker(cfg).drain()
    res = agent.status(sid)["result"]
    assert res["status"] == "ok" and res["split"] == "validation"


def test_next_bare_code_works_after_a_task_stops_at_bad_data(hub, provider_files, tmp_path,  # noqa: F811
                                                            monkeypatch):
    """As in a multi-task email: the first command (with the hub) hits a data problem;
    the next task's command has just the code."""
    import pandas as pd
    store, url = hub
    data, _ = provider_files
    store.set_setting("confidential", {"image": f"r/sealed@{DIGEST}", "digest": DIGEST,
                                       "workload_sa": "wl@p", "hardware": "test"})
    first, _ = store.add_enrollment(_split_task(tmp_path, name="first"))
    second, _ = store.add_enrollment(_split_task(tmp_path, name="second"))
    monkeypatch.setattr(conf, "check_gcloud", lambda project=None: None)
    pd.read_csv(data).drop(columns=["sequence"]).to_csv(tmp_path / "bad.csv", index=False)
    home = str(tmp_path / "provider")
    with pytest.raises(SystemExit, match="Fix it"):
        cli.main(["connect-confidential", first, "--hub", url, "--data", str(tmp_path / "bad.csv"),
                  "--project", "p", "--dir", home, "--yes"])
    uploaded = {}
    monkeypatch.setattr(conf, "setup_provider_cloud", lambda project, digest, sa, gpu, region=None: {
        "PROVIDER_PROJECT_NUMBER": "1", "POOL": "bmb-eval", "PROVIDER_ID": "attestation",
        "KEY": "k", "BUCKET": "gs://b"})
    monkeypatch.setattr(conf, "upload_sealed",
                        lambda project, key, bucket, task, plaintext: uploaded.update({task: plaintext}))
    cli.main(["connect-confidential", second, "--data", str(data), "--dir", home, "--yes"])
    assert set(uploaded) == {"second"}


def test_hub_confidential_endpoints(hub):  # noqa: F811
    import urllib.request
    store, url = hub
    with pytest.raises(Exception):
        urllib.request.urlopen(f"{url}/v1/confidential")          # not set up: 404
    store.set_setting("confidential", {"digest": DIGEST})
    assert json.loads(urllib.request.urlopen(f"{url}/v1/confidential").read())["digest"] == DIGEST


def test_sealed_node_status_reaches_the_hub(hub, provider_files, tmp_path):  # noqa: F811
    from bmb_eval.node import HubAPI
    store, url = hub
    data, task_dir = provider_files
    code, _ = store.add_enrollment(task_dir)
    creds = HubAPI(url).activate(code, "sealed-test")
    conf.STATUS.clear()
    conf.say(step="selftest", task="binding", failed=0)
    HubAPI(url, creds["secret"]).hello({}, False, [], conf.STATUS)
    st = json.loads(store.q("SELECT status FROM nodes WHERE id=?", (creds["node_id"],), one=True)[0])
    assert st["selftest"]["failed"] == 0 and "at" in st["selftest"]


def test_launcher_starts_only_offline_sealed_nodes_with_work(hub, provider_files):  # noqa: F811
    import time as _t
    from bmb_eval import sealed_launcher as L
    from bmb_eval.node import HubAPI
    store, url = hub
    data, task_dir = provider_files
    code, _ = store.add_enrollment(task_dir)
    creds = HubAPI(url).activate(code, "sealed-test")
    nid = creds["node_id"]
    ptr = {"PROVIDER_PROJECT_NUMBER": "1", "POOL": "p", "PROVIDER_ID": "a", "KEY": "k",
           "BUCKET": "gs://b", "digest": DIGEST}
    store.q("UPDATE nodes SET confidential=? WHERE id=?", (json.dumps(ptr), nid))
    assert L.due(store) == []                                     # no queued work
    task = store.q("SELECT task FROM node_tasks WHERE node_id=?", (nid,), one=True)[0]
    store.q("INSERT INTO submissions (id, task, agent, created, status, manifest_id) VALUES "
            "('s1', ?, 'a', ?, 'queued', 'm')", (task, _t.time()))
    store.q("UPDATE nodes SET last_seen=? WHERE id=?", (_t.time(), nid))
    assert L.due(store) == []                                     # node is online
    store.q("UPDATE nodes SET last_seen=? WHERE id=?", (_t.time() - 3600, nid))
    assert [n for n, _ in L.due(store)] == [nid]                  # offline + queued -> launch
    store.set_setting(f"sealed_launch:{nid}", {"at": _t.time()})
    assert L.due(store) == []                                     # cooldown after a launch
    # It refused work (self-test failed) on this image: not relaunched until a new image.
    store.set_setting(f"sealed_launch:{nid}", {"at": _t.time() - 3600, "digest": DIGEST})
    store.q("UPDATE nodes SET status=? WHERE id=?",
            (json.dumps({"refused": {"reason": "x", "at": _t.time() - 3000}}), nid))
    assert L.due(store, digest=DIGEST) == []
    assert [n for n, _ in L.due(store, digest="sha256:" + "cd" * 32)] == [nid]
    # A refusal from before its last launch on this image (an earlier image's, say) doesn't count.
    store.q("UPDATE nodes SET status=? WHERE id=?",
            (json.dumps({"refused": {"reason": "x", "at": _t.time() - 90000}}), nid))
    assert [n for n, _ in L.due(store, digest=DIGEST)] == [nid]
    body = L.instance_body("bmb-sealed-x", "us-central1-a", "SPOT", "proj",
                           {"image": "img@sha256:1", "workload_sa": "wl@p", "gpu_preview": True}, ptr)
    meta = {i["key"]: i["value"] for i in body["metadata"]["items"]}
    assert meta["tee-env-BUCKET"] == "gs://b" and "tee-env-digest" not in meta
    assert "tee-container-log-redirect" not in meta                # production: no logs
    assert "tee-signed-image-repos" not in meta
    signed = L.instance_body("bmb-sealed-x", "us-central1-a", "SPOT", "proj",
                             {"image": "img@sha256:1", "workload_sa": "wl@p", "signed_repo": "r/img"},
                             {**ptr, "signing_key": "ECDSA_P256_SHA256:" + "a" * 64})
    smeta = {i["key"]: i["value"] for i in signed["metadata"]["items"]}
    assert smeta["tee-signed-image-repos"] == "r/img" and "tee-env-signing_key" not in smeta
    assert body["scheduling"]["provisioningModel"] == "SPOT"
    # Default network: a public address. The restricted network: its regional subnet and none.
    assert body["networkInterfaces"] == [{"network": "global/networks/default", "accessConfigs": [
        {"type": "ONE_TO_ONE_NAT", "name": "External NAT"}]}]
    sealed = L.instance_body("bmb-sealed-x", "europe-west4-c", "SPOT", "proj",
                             {"image": "img@sha256:1", "workload_sa": "wl@p"}, ptr, "bmb-sealed")
    assert sealed["networkInterfaces"] == [{
        "network": "projects/proj/global/networks/bmb-sealed",
        "subnetwork": "projects/proj/regions/europe-west4/subnetworks/bmb-sealed"}]


def test_preempted_sealed_node_loses_nothing(hub, provider_files, tmp_path):  # noqa: F811
    """A job held by a node whose VM vanished goes back to the queue (hub), and the
    restarted node forgets it instead of failing it (no quota or final used)."""
    import time as _t
    from bmb_eval import sealed_launcher as L
    from bmb_eval.node import HubAPI
    from bmb_eval.store import Store
    store, url = hub
    data, task_dir = provider_files
    code, _ = store.add_enrollment(task_dir)
    creds = HubAPI(url).activate(code, "sealed-test")
    nid = creds["node_id"]
    store.q("UPDATE nodes SET confidential=?, last_seen=? WHERE id=?",
            (json.dumps({"BUCKET": "gs://b"}), _t.time() - 3600, nid))
    task = store.q("SELECT task FROM node_tasks WHERE node_id=?", (nid,), one=True)[0]
    store.q("INSERT INTO submissions (id, task, agent, created, status, node_id, manifest_id, split) VALUES "
            "('f1', ?, 'a', ?, 'assigned', ?, 'm', 'test')", (task, _t.time(), nid))
    assert L.reclaim(store) == 1
    assert store.q("SELECT status, node_id FROM submissions WHERE id='f1'", one=True) == ("queued", None)
    assert [n for n, _ in L.due(store)] == [nid]

    node_store = Store(tmp_path)                    # the node's store, restored from the bucket
    node_store.add("f1", task, "a", 0, "test")
    node_store.start("f1")                          # it was running when the VM died
    assert node_store.count_final(task) == 1
    from bmb_eval.node import Worker
    w = Worker.__new__(Worker)
    w.store, w.queue_dir, w.cfg = node_store, tmp_path / "queue", type("C", (), {"state_dir": tmp_path})()
    w.queue_dir.mkdir()
    assert w.drop_lost_jobs() == 1
    assert node_store.count_final(task) == 0 and not node_store.has("f1")


def test_flex_start_request_shape():
    from bmb_eval import sealed_launcher as L
    body = L.instance_body("n", "us-central1-a", "FLEX_START", "p",
                           {"image": "i@sha256:1", "workload_sa": "wl@p", "gpu_preview": True}, {})
    assert body["scheduling"]["provisioningModel"] == "FLEX_START"
    assert body["params"]["requestValidForDuration"]["seconds"] == str(L.FLEX_WAIT_S)
    assert "maxRunDuration" in body["scheduling"]
    assert all(m in ("FLEX_START", "SPOT") for _, m in L.PLACES)    # no on-demand for this machine


def test_bucket_with_two_nodes_serves_only_the_launched_one(tmp_path, monkeypatch):
    """A provider who connected tasks from two machines has two node identities in
    one bucket: the VM the hub launches for one node serves only that node's tasks
    (before, every VM refused to start)."""
    from bmb_eval import sealed_launcher as L
    tasks = {"a": (tmp_path, tmp_path, {"node_id": "node_1"}),
             "b": (tmp_path, tmp_path, {"node_id": "node_1"}),
             "old": (tmp_path, tmp_path, {"node_id": "node_0"})}
    assert sorted(conf.for_node(tasks, "node_1")) == ["a", "b"]
    assert sorted(conf.for_node(tasks, "node_0")) == ["old"]
    assert conf.for_node(tasks, "node_9") == {}
    with pytest.raises(ValueError):
        conf.for_node(tasks, None)                       # unnamed VM: still refuses to guess
    assert sorted(conf.for_node({k: tasks[k] for k in "ab"}, None)) == ["a", "b"]

    calls = []
    monkeypatch.setattr(L, "_call", lambda m, url, body=None: calls.append((m, body)) or
                        ({"error": {"code": 404}} if m == "GET" else {"status": "DONE"}))
    monkeypatch.setattr(L, "_wait", lambda op, timeout=300: op)
    L.launch("node_1", {"BUCKET": "gs://b", "digest": "sha256:1"},
             {"image": "i@sha256:1", "workload_sa": "wl@p"}, project="p")
    body = next(b for m, b in calls if m == "POST")
    meta = {i["key"]: i["value"] for i in body["metadata"]["items"]}
    assert meta["tee-env-BMB_NODE_ID"] == "node_1"


def test_sealed_state_is_per_node_and_keeps_legacy_counts(tmp_path):
    class Blob:
        def __init__(self, store, name): self.store, self.name = store, name
        def exists(self): return self.name in self.store
        def download_as_bytes(self): return self.store[self.name]
        def upload_from_string(self, b): self.store[self.name] = b

    class Bucket(dict):
        def blob(self, name): return Blob(self, name)

    class Kms:
        def encrypt(self, name, plaintext): return type("R", (), {"ciphertext": plaintext})()
        def decrypt(self, name, ciphertext): return type("R", (), {"plaintext": ciphertext})()

    class Store:
        def __init__(self, raw): self.lock, self.db = __import__("threading").Lock(), type("D", (), {"serialize": lambda s: raw})()

    bucket = Bucket()
    legacy = conf.SealedState(bucket, Kms(), "k")                  # a node started before this change
    legacy.save(Store(b"legacy counts"))
    one = conf.SealedState(bucket, Kms(), "k", "node_1")
    assert one.load(tmp_path / "a.db") and (tmp_path / "a.db").read_bytes() == b"legacy counts"
    one.save(Store(b"node_1 counts"))
    two = conf.SealedState(bucket, Kms(), "k", "node_2")
    two.save(Store(b"node_2 counts"))
    assert conf.SealedState(bucket, Kms(), "k", "node_1").load(tmp_path / "b.db")
    assert (tmp_path / "b.db").read_bytes() == b"node_1 counts"     # not overwritten by node_2
    assert sorted(k for k in bucket if "state-" in k) == ["bmb/state-node_1.enc", "bmb/state-node_2.enc"]


def test_selftest_skips_a_task_with_no_validation_rows(tmp_path, monkeypatch):
    """A published-test-set task can have an empty validation half. Its self-test used
    to crash (first row of an empty table), which stopped the whole sealed node."""
    import types
    import pandas as pd
    pd.DataFrame({"row_id": pd.Series([], dtype=str)}).to_parquet(tmp_path / "samples.parquet")
    field = types.SimpleNamespace(name="row_id")
    t = types.SimpleNamespace(inputs=tmp_path / "samples.parquet", answers=tmp_path / "answers.parquet",
                              contract=types.SimpleNamespace(inputs=[field]))
    cfg = types.SimpleNamespace(tasks={"empty": t}, state_dir=tmp_path, backend="bwrap")
    monkeypatch.setattr("bmb_eval.runner.Runner", lambda *a, **k: pytest.fail("ran attacks"))
    assert cli._selftest(cfg, "empty", verbose=False) == 0
    assert '"skipped": true' in (tmp_path / "audit.jsonl").read_text()


def test_exited_sealed_vm_is_deleted_so_its_disk_frees_quota(hub, provider_files, monkeypatch):  # noqa: F811
    import time as _t
    from bmb_eval import sealed_launcher as L
    from bmb_eval.node import HubAPI
    store, url = hub
    _, task_dir = provider_files
    code, _ = store.add_enrollment(task_dir)
    nid = HubAPI(url).activate(code, "sealed-test")["node_id"]
    store.q("UPDATE nodes SET confidential=?, last_seen=? WHERE id=?",
            (json.dumps({"BUCKET": "gs://b"}), _t.time() - 3600, nid))
    store.set_setting(f"sealed_launch:{nid}", {"at": _t.time() - 3600, "zone": "z1"})
    status = {"value": "RUNNING"}
    calls = []
    monkeypatch.setattr(L, "_call", lambda m, u, b=None: calls.append(m) or
                        ({"status": status["value"]} if m == "GET" else {"status": "DONE"}))
    monkeypatch.setattr(L, "_wait", lambda op, timeout=300: op)
    assert L.remove_stopped(store, project="p") == 0 and "DELETE" not in calls   # still running
    status["value"] = "TERMINATED"
    assert L.remove_stopped(store, project="p") == 1 and calls[-1] == "DELETE"
    assert L.remove_stopped(store, project="p") == 0                              # done once


def test_hub_passes_through_only_uv_and_python_release_files(hub, monkeypatch):  # noqa: F811
    import io as _io
    import urllib.request
    store, url = hub
    fetched = []

    def fake_urlopen(u, timeout=60):
        fetched.append(u)
        return _io.BytesIO(b"release bytes")
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)    # stands in for GitHub

    def get(path):
        import http.client
        from urllib.parse import urlsplit
        c = http.client.HTTPConnection(urlsplit(url).hostname, urlsplit(url).port)
        c.request("GET", path)
        r = c.getresponse()
        return r.status, r.read()
    assert get("/dl/uv/0.13.1/uv-x86_64-unknown-linux-musl.tar.gz") == (200, b"release bytes")
    assert fetched == ["https://github.com/astral-sh/uv/releases/download/0.13.1/"
                       "uv-x86_64-unknown-linux-musl.tar.gz"]
    assert get("/dl/uv/0.13.1/uv-x86_64-unknown-linux-musl.tar.gz")[0] == 200
    assert len(fetched) == 1                                   # served from the cache
    # uv asks for Python builds with "+" escaped
    assert get("/dl/python/20261013/cpython-3.12.15%2B20261013-x86_64-unknown-linux-gnu-"
               "install_only_stripped.tar.gz")[0] == 200
    assert fetched[-1].endswith("/20261013/cpython-3.12.15%2B20261013-x86_64-unknown-linux-gnu-"
                                "install_only_stripped.tar.gz")
    assert get("/dl/other/1/x")[0] in (401, 404)               # only uv and python
    assert get("/dl/uv/../../etc/passwd")[0] in (401, 404)
    assert get("/dl/python/../x")[0] in (401, 404)
    assert get("/dl/python/%2E%2E/x")[0] in (401, 404)


def test_sealed_connect_reports_google_cloud_refusals(hub, provider_files, tmp_path,  # noqa: F811
                                                      monkeypatch):
    store, url = hub
    data, _ = provider_files
    store.set_setting("confidential", {"image": f"r/sealed@{DIGEST}", "digest": DIGEST,
                                       "workload_sa": "wl@p", "hardware": "test"})
    code, _ = store.add_enrollment(_split_task(tmp_path, name="refused"))
    monkeypatch.setattr(conf, "check_gcloud", lambda project=None: None)
    monkeypatch.setattr("bmb_eval.hub.alert", lambda store, text: None)

    def refuse(msg):
        def f(*a, **k):
            raise conf.GcloudError(msg)
        return f
    home = str(tmp_path / "provider")
    for msg, reason in [("Google Cloud refused `gcloud kms keyrings`:\n  PERMISSION_DENIED", "gcloud_refused"),
                        ("violates constraints/gcp.resourceLocations", "region_blocked")]:
        monkeypatch.setattr(conf, "setup_provider_cloud", refuse(msg))
        with pytest.raises(SystemExit):
            cli.main(["connect-confidential", code, "--hub", url, "--data", str(data),
                      "--project", "p", "--dir", home, "--yes"])
        assert store.q("SELECT step, reason FROM setup_reports ORDER BY at DESC", one=True) == \
            ("cloud_setup", reason)
    [p] = store.setup_problems()
    assert p["reason"] == "region_blocked" and not p["resolved"]


def test_sealed_image_pins_its_own_dependencies_too():
    """The workload installs with --no-deps. Model-package parity alone misses boot dependencies."""
    import re
    from pathlib import Path

    from packaging.requirements import Requirement
    from packaging.utils import canonicalize_name

    root = Path(__file__).resolve().parents[1] / "deploy" / "confidential"
    pins = {}
    for block in re.split(r"\n(?=\S)", (root / "requirements.lock").read_text()):
        if match := re.match(r"([\w.-]+)==([^\s;\\]+)", block):
            assert re.search(r"--hash=sha256:[0-9a-f]{64}\b", block)
            pins[canonicalize_name(match[1])] = match[2]
    requirements = [Requirement(line.split("#")[0].strip())
                    for line in (root / "requirements.in").read_text().splitlines()
                    if line.split("#")[0].strip()]
    assert "pynacl" in {canonicalize_name(r.name) for r in requirements}
    missing = [str(r) for r in requirements if canonicalize_name(r.name) not in pins
               or not r.specifier.contains(pins[canonicalize_name(r.name)], prereleases=True)]
    assert not missing, f"Missing or incompatible sealed worker dependencies: {missing}"


def test_sealed_image_offers_models_the_same_packages_as_any_other_node():
    """A model must find on a sealed node exactly what the sandbox image gives it: the
    absci_polyreactivity ESM-2 reference failed there with predict_import_failed because the
    sealed image had transformers 5.20 against torch 2.5.1 (transformers needs >= 2.6, so it
    disabled its torch backend) and no rdkit, lightgbm or xgboost at all. Both locks are
    generated from the same list (deploy/confidential/lock.sh), so they must agree."""
    import re
    from pathlib import Path as P
    root = P(__file__).resolve().parents[1]

    def pins(path) -> dict:
        return dict(re.findall(r"^([A-Za-z0-9_.-]+)==(\S+?)\s*\\?$", path.read_text(), re.M))

    sealed = pins(root / "deploy" / "confidential" / "requirements.lock")
    sandbox = pins(root / "sandbox" / "requirements.lock")
    assert sandbox and sealed
    wanted = [ln.split("#")[0].split(">=")[0].split("==")[0].strip().lower()
              for ln in (root / "sandbox" / "requirements.txt").read_text().splitlines()
              if ln.split("#")[0].strip()]
    missing = [p for p in wanted if p not in sealed]
    assert not missing, f"the sealed image lacks {missing}; run deploy/confidential/lock.sh"
    differs = {p: (sealed[p], sandbox[p]) for p in sandbox if p in sealed and sealed[p] != sandbox[p]}
    assert not differs, f"sealed vs sandbox version differs: {differs}; run deploy/confidential/lock.sh"
