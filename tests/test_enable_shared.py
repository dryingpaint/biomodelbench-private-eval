import hashlib
import json

import pytest
from test_hub_store import _req, hub, NODE_SECRET

from bmb_eval import enable_shared as e, sealed_launcher as vm
from bmb_eval.hub import HubStore


@pytest.fixture
def store(tmp_path):
    s = HubStore(tmp_path)
    install_fixture(s)
    return s


def install_fixture(s):
    s.q("INSERT INTO nodes(id,name,secret_sha256,created,confidential) VALUES (?,'fixture','unused',0,?)",
        (e.NODE,json.dumps(e.POINTERS)))
    s.q("INSERT INTO node_tasks VALUES (?,?,NULL)", (e.TASK,e.NODE))
    s.q("INSERT INTO enrollments(code,task,files,created,used_by,version) VALUES ('fixture',?,'{}',0,?,6)",
        (e.TASK,e.NODE))
    for key, value in [(e.SETTING,e.INTAKE),(e.HISTORY,e.INTAKE),("sealed_isolation:"+e.NODE,e.ISOLATION),
                       ("confidential",{"image":"existing-default"}),("sealed_pilot:other",{"upload_only":True})]:
        s.set_setting(key,value)


def test_pause_drains_worker_and_keeps_other_nodes_working(hub):
    from bmb_eval.hub import _h
    s, url, _, _ = hub
    install_fixture(s)
    s.q("UPDATE nodes SET secret_sha256=? WHERE id=?", (_h("enable-test"),e.NODE))
    s.q("INSERT INTO node_tasks VALUES ('other','node_1',NULL)")
    s.q("INSERT INTO manifests VALUES ('m',?)", (json.dumps({"files":[]}),))
    for n,task in enumerate([e.TASK,e.TASK,"other"]):
        s.q("INSERT INTO submissions(id,task,agent,created,status,manifest_id) VALUES (?,?,'a',?,'queued','m')",
            (str(n),task,n))
    poll = "/v1/node/next"
    e.set_mode(s,"activate")
    assert _req(url,poll,"enable-test")[1]["submission_id"] == "0"
    e.set_mode(s,"pause")
    for path in [poll,poll+"?bundle_id=m&split=validation&submitter=a&tasks="+e.TASK]:
        assert _req(url,path,"enable-test") == (204,None)
    assert _req(url,"/v1/node/results/0","enable-test",{"ok":True})[0] == 200
    assert s.q("SELECT id,status FROM submissions WHERE task=? ORDER BY id",(e.TASK,)) == [("0","done"),("1","queued")]
    assert _req(url,poll,NODE_SECRET)[1]["submission_id"] == "2"
    e.set_mode(s,"activate")
    assert _req(url,poll,"enable-test")[1]["submission_id"] == "1"


def test_only_compute_setting_changes_and_rolls_back(store):
    snapshot = lambda: dict(store.q("SELECT key,value FROM settings"))
    original = snapshot()
    assert e.set_mode(store,"check") == "upload only" and snapshot() == original
    with pytest.raises(ValueError,match="Upload only"):
        vm.approved_image(store,e.POINTERS,e.NODE)
    assert e.set_mode(store,"activate") == "shared scoring enabled"
    assert {k for k,v in snapshot().items() if v != original[k]} == {e.SETTING}
    assert vm.approved_image(store,e.POINTERS,e.NODE) == e.ACTIVE
    assert vm.approved_image(store,{}, "legacy") == {"image":"existing-default"}
    e.set_mode(store,"pause")
    assert snapshot() == original


@pytest.mark.parametrize("drift",["identity","digest","bucket","additional-task","additional-node","revision","isolation"])
def test_rejects_drift_on_activation_and_dispatch(store,drift):
    e.set_mode(store,"activate")
    ptr = dict(e.POINTERS)
    if drift in ("digest","bucket"):
        ptr["BUCKET" if drift=="bucket" else "digest"]="unexpected"
        store.q("UPDATE nodes SET confidential=?", (json.dumps(ptr),))
    elif drift == "additional-task":
        store.q("INSERT INTO node_tasks VALUES (?,?,NULL)", ("other",e.NODE))
    elif drift == "additional-node":
        store.q("INSERT INTO node_tasks VALUES (?,?,NULL)", (e.TASK,"other"))
    elif drift == "revision":
        store.q("UPDATE enrollments SET version=7")
    elif drift == "identity":
        store.set_setting(e.HISTORY,{**e.INTAKE,"workload_sa":"other"})
    else:
        store.set_setting("sealed_isolation:"+e.NODE, {**e.ISOLATION,"namespace":"other"})
    with pytest.raises(ValueError):
        e.set_mode(store,"activate")
    with pytest.raises(ValueError):
        vm.approved_image(store,ptr,e.NODE)


def test_reviewed_limits_preserve_the_approved_worker(store, monkeypatch):
    e.set_mode(store, "activate")
    files = {"score.py": "same", "contract.yaml": "reviewed"}
    canonical = json.dumps(files, sort_keys=True, separators=(",", ":"))
    monkeypatch.setattr(e, "V7_PACKAGE_SHA256", hashlib.sha256(canonical.encode()).hexdigest())
    old = store.q("SELECT contract FROM node_tasks WHERE task=?", (e.TASK,))
    store.q("UPDATE enrollments SET version=7,files=?", (json.dumps(files),))
    assert e.set_mode(store, "check") == "shared scoring enabled"
    assert vm.approved_image(store, e.POINTERS, e.NODE) == e.ACTIVE
    assert store.q("SELECT contract FROM node_tasks WHERE task=?", (e.TASK,)) == old
    for version, changed in [(7, "invalid"), (7, json.dumps({**files, "score.py": "new"})),
                             (8, json.dumps(files))]:
        store.q("UPDATE enrollments SET version=?,files=?", (version, changed))
        with pytest.raises(ValueError):
            e.set_mode(store, "activate")
        with pytest.raises(ValueError):
            vm.approved_image(store, e.POINTERS, e.NODE)


def test_existing_enable_upload_preserves_reported_limits_until_worker_hello(store):
    approved = json.dumps({"version": 6, "limits": {"submissions_total": 5}})
    store.q("UPDATE node_tasks SET contract=? WHERE task=?", (approved, e.TASK))
    store.q("UPDATE enrollments SET version=7 WHERE task=?", (e.TASK,))
    with pytest.raises(KeyError):
        store.activate("fixture", None, "not the provider", isolated=True)
    response = store.activate("fixture", e.NODE, "existing", isolated=True)
    assert response == {"task": e.TASK, "node_id": e.NODE}
    assert store.q("SELECT contract FROM node_tasks WHERE task=?", (e.TASK,)) == [(approved,)]


def test_competing_job_delays_launch(store):
    e.set_mode(store,"activate")
    # Non-sealed (public/Modal/on-prem) work does not share GCP H100 capacity and does not defer Enable.
    store.q("INSERT INTO nodes(id,name,secret_sha256,created,confidential) VALUES ('pub','pub','u',0,NULL)")
    store.q("INSERT INTO node_tasks VALUES ('other_public','pub',NULL)")
    store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) VALUES ('p','a','other_public',0,'queued','m')")
    assert vm.approved_image(store,e.POINTERS,e.NODE) == e.ACTIVE
    # Another sealed confidential node's work still takes priority over shared Enable dispatch.
    store.q("INSERT INTO nodes(id,name,secret_sha256,created,confidential) VALUES ('sealed_other','s','u',0,'{}')")
    store.q("INSERT INTO node_tasks VALUES ('other','sealed_other',NULL)")
    store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) VALUES ('s','a','other',0,'queued','m')")
    with pytest.raises(ValueError,match="defer"):
        vm.approved_image(store,e.POINTERS,e.NODE)
    assert store.q("SELECT status FROM submissions ORDER BY id") == [("queued",), ("queued",)]


def test_vm_uses_only_enrolled_metadata_and_identity(store,monkeypatch):
    e.set_mode(store,"activate")
    conf=vm.approved_image(store,e.POINTERS,e.NODE)
    monkeypatch.setattr(vm,"_project",lambda:e.PROJECT)
    calls=[]
    def cloud(method,url,body=None):
        calls.append((method,url,body))
        return {"error":{"code":404}} if method=="GET" else {"status":"DONE","operationType":"insert","targetId":"17"}
    monkeypatch.setattr(vm,"_call",cloud)
    assert "error" not in vm.launch(e.NODE,e.POINTERS,conf)
    posts=[b for m,_,b in calls if m=="POST"]
    assert len(posts)==1 and all(m!="DELETE" for m,_,_ in calls)
    assert all(f"/projects/{e.PROJECT}/zones/" in u for _,u,_ in calls)
    body=posts[0]
    assert body["confidentialInstanceConfig"]["confidentialInstanceType"]=="TDX"
    assert body["serviceAccounts"][0]["email"]==e.RELEASE["workload_sa"]
    meta={it["key"]:it["value"] for it in body["metadata"]["items"]}
    assert meta["tee-env-KEY"]==e.POINTERS["KEY"] and meta["tee-env-BUCKET"]==e.POINTERS["BUCKET"]
    assert meta["tee-image-reference"]==e.RELEASE["image"]
    calls.clear()
    for node, ptr, settings in [("other",e.POINTERS,conf), (e.NODE,{},conf),
                                (e.NODE,e.POINTERS,{**conf,"pilot_task":"other"})]:
        assert "error" in vm.launch(node,ptr,settings) and not calls


def test_foreign_vm_never_removed(store,monkeypatch):
    monkeypatch.setattr(vm,"_project",lambda:e.PROJECT)
    e.set_mode(store,"activate")
    conf=vm.approved_image(store,e.POINTERS,e.NODE)
    calls=[]
    def occupied(method,url):
        calls.append(method)
        return {"status":"TERMINATED","labels":{"bmb-pilot-node":"other"}}
    monkeypatch.setattr(vm,"_call",occupied)
    assert "error" in vm.launch(e.NODE,e.POINTERS,conf)
    store.set_setting("sealed_launch:"+e.NODE,{"at":1,"zone":vm.PLACES[0][0],"pilot_project":e.PROJECT,"shared_enable_v6":True})
    assert vm.remove_stopped(store,now=999999)==0 and calls==["GET","GET"]
