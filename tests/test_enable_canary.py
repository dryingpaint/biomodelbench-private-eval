import json
import hashlib

import pytest

from bmb_eval import enable_canary as c
from bmb_eval.hub import HubStore


@pytest.fixture
def setup(tmp_path, monkeypatch):
    store = HubStore(tmp_path)
    code, node = "TEST-CODE", "node_0123456789ab"
    files = {"contract.yaml": f"id: {c.TASK}\n", "synthetic-cells/cells.parquet": "fixture"}
    normalized = {**files, "contract.yaml": f"id: {c.ORIGINAL}\n"}
    monkeypatch.setattr(c, "PACKAGE", hashlib.sha256(json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
    store.q("INSERT INTO enrollments (code, task, files, created, used_by, version) VALUES (?,?,?,0,?,1)",
            (code, c.TASK, json.dumps(files), node))
    store.q("INSERT INTO node_tasks VALUES (?,?,NULL)", (c.TASK, node))
    ns = hashlib.sha256(("bmb-stream:" + code).encode()).hexdigest()[:16]
    ring = "bmb-s-" + ns
    ptr = {"PROVIDER_PROJECT_NUMBER": c.NUMBER, "POOL": ring, "PROVIDER_ID": "attestation",
           "KEY": f"projects/{c.PROJECT}/locations/us-central1/keyRings/{ring}/cryptoKeys/data",
           "BUCKET": f"gs://{c.PROJECT}-{ring}", "digest": c.DIGEST}
    store.q("INSERT INTO nodes (id, name, secret_sha256, created,confidential) VALUES (?,'synthetic','unused',0,?)", (node, json.dumps(ptr)))
    store.set_setting("sealed_isolation:" + node, {"task": c.TASK, "namespace": ns})
    release = {"pilot_task": c.TASK, "pilot_project": c.PROJECT, "image": c.IMAGE, "digest": c.DIGEST,
               "bundle_format": 2, "workload_sa": c.ACCOUNT}
    store.set_setting("sealed_pilot:" + c.TASK, release)
    store.q("INSERT INTO submissions (id, task, agent, created,status,manifest_id) VALUES ('s',?,'test',0,'queued','m')", (c.TASK,))
    calls = []
    def compute(method, url, body=None):
        calls.append((method, url, body))
        return {"error": {"code": 404}} if method == "GET" else {"name": "op"}
    monkeypatch.setattr(c.vm, "_project", lambda: c.PROJECT)
    monkeypatch.setattr(c.vm, "_call", compute)
    return store, node, files, ptr, release, calls


def test_manual_create_only(setup):
    store, node, _, _, _, calls = setup
    assert c.vm.due(store) == []
    assert c.run(store)["state"] == "requested"
    assert [x[0] for x in calls] == ["GET", "POST"]
    body = calls[1][2]
    assert body["scheduling"]["maxRunDuration"] == {"seconds": "3600"}
    assert body["labels"]["bmb-pilot-node"] == node
    assert body["serviceAccounts"][0]["email"] == c.ACCOUNT


@pytest.mark.parametrize("change", ["real", "mixed", "files", "bucket", "key", "pool", "number", "identity",
                                    "image", "upload", "otherjob", "empty"])
def test_fail_before_compute(setup, change):
    store, node, files, ptr, release, calls = setup
    if change == "real":
        store.set_setting("sealed_isolation:" + node, {"task": c.ORIGINAL})
    elif change == "mixed":
        store.q("INSERT INTO node_tasks VALUES (?,?,NULL)", (c.ORIGINAL,node))
    elif change == "files":
        store.q("UPDATE enrollments SET files=?", (json.dumps({**files, "extra":"unexpected"}),))
    elif change in ("bucket","key","pool","number"):
        k = {"bucket":"BUCKET","key":"KEY","pool":"POOL","number":"PROVIDER_PROJECT_NUMBER"}[change]
        store.q("UPDATE nodes SET confidential=?", (json.dumps({**ptr, k:"other"}),))
    elif change in ("identity", "image", "upload"):
        k = {"identity":"workload_sa","image":"image","upload":"upload_only"}[change]
        store.set_setting("sealed_pilot:" + c.TASK, {**release, k:"other"})
    elif change == "otherjob":
        store.q("UPDATE submissions SET task=?", (c.ORIGINAL,))
    else:
        store.q("UPDATE submissions SET status='done'")
    with pytest.raises(ValueError):
        c.run(store)
    assert calls == []


@pytest.mark.parametrize("response", [{"status":"TERMINATED"}, {"status":"RUNNING"}, {"error":{"code":403}}])
def test_never_replaces_vm(setup, monkeypatch, response):
    store, *_, calls = setup
    monkeypatch.setattr(c.vm, "_call", lambda method,*args: calls.append(method) or response)
    with pytest.raises(ValueError, match="name is free"):
        c.run(store)
    assert calls == ["GET"]
