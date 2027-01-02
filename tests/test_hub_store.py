"""Hub storage and job hand-out at scale: manifests stored once, links signed before
a node asks, abandoned uploads dropped, concurrent polls, and the move of manifests
out of older hub.db files."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from bmb_eval import hub as hub_mod
from bmb_eval.blobs import manifest_id
from bmb_eval.errors import EvalError

REPO = Path(__file__).resolve().parents[1]
NODE_SECRET = "bmbn_test"


class SigningBlobs(hub_mod.DiskBlobs):
    """Disk storage with GCS's signed-link cache: download() signs (and counts it), signed()
    only looks a link up."""

    def __init__(self, *a):
        super().__init__(*a)
        self.links, self.signatures = {}, []

    def download(self, agent, sha, size, ahead=0):
        self.signatures.append(sha)
        self.links[(agent, sha)] = link = {"url": f"https://signed/{agent}/{sha}/{len(self.signatures)}",
                                           "headers": {}, "auth": False}
        return link

    def signed(self, agent, sha):
        return self.links.get((agent, sha))


def _serve(tmp_path, blobs_cls=hub_mod.DiskBlobs):
    store = hub_mod.HubStore(tmp_path / "hub_state")
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), None)
    url = f"http://127.0.0.1:{httpd.server_address[1]}"
    blobs = blobs_cls(tmp_path / "hub_state" / "blobs", url)
    httpd.RequestHandlerClass = handler = hub_mod.make_handler(store, blobs, url, REPO, 64)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    store.q("INSERT INTO nodes (id, secret_sha256, name, created, last_seen, accepting) "
            "VALUES ('node_1', ?, 'n', 0, NULL, 1)", (hub_mod._h(NODE_SECRET),))
    return store, url, blobs, handler, httpd


@pytest.fixture
def hub(tmp_path):
    store, url, blobs, handler, httpd = _serve(tmp_path)
    yield store, url, blobs, handler
    httpd.shutdown()
    httpd.server_close()


@pytest.fixture
def signing_hub(tmp_path):
    store, url, blobs, handler, httpd = _serve(tmp_path, SigningBlobs)
    yield store, url, blobs, handler
    httpd.shutdown()
    httpd.server_close()


def _req(url, path, token, body=None, method=None):
    req = urllib.request.Request(url + path, data=None if body is None else json.dumps(body).encode(),
                                 method=method or ("POST" if body is not None else "GET"),
                                 headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, (json.loads(raw) if (raw := r.read()) else None)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _serve_tasks(store, *tasks):
    for t in tasks:
        store.q("INSERT INTO node_tasks VALUES (?, 'node_1', NULL)", (t,))


def _bundle(n_files=3, tag="a"):
    """A manifest and the bytes of each of its files."""
    data = {f"w{i}.bin": f"{tag}{i}".encode() * 10 for i in range(n_files)}
    data["predict.py"] = f"# {tag}\n".encode()
    files = [{"path": p, "sha256": hashlib.sha256(b).hexdigest(), "size": len(b)} for p, b in data.items()]
    return {"files": files}, {f["sha256"]: data[f["path"]] for f in files}


def _upload(blobs, contents):
    for sha, b in contents.items():
        blobs.cache.put(sha, len(b), io.BytesIO(b).read)


def _drain(presigner):
    presigner._bundles.submit(lambda: None).result(timeout=30)


def test_family_manifest_is_stored_once(hub):
    store, url, blobs, _ = hub
    tasks = [f"ds{i}" for i in range(45)]
    _serve_tasks(store, *tasks)
    store.set_family("fam", tasks)
    token = store.add_agent("a1")
    manifest, contents = _bundle()
    _upload(blobs, contents)
    code, sub = _req(url, "/v1/tasks/fam/submissions", token, {"manifest": manifest})
    assert code == 201 and len(sub["tasks"]) == 45
    _req(url, "/v1/tasks/fam/submissions", token, {"manifest": manifest})      # same bundle again
    assert store.q("SELECT COUNT(*) FROM manifests", one=True)[0] == 1
    assert store.q("SELECT COUNT(*), COUNT(DISTINCT manifest_id) FROM submissions", one=True) == (90, 1)
    assert _req(url, f"/v1/submissions/{sub['submission_id']}/commit", token, {})[0] == 202
    code, job = _req(url, "/v1/node/next", NODE_SECRET)
    assert code == 200 and job["manifest"] == manifest and job["bundle_id"] == manifest_id(manifest)
    assert set(job["downloads"]) == set(contents)


def test_validation_ladder_without_a_previous_best(hub):
    """A reported null ladder result isn't pending, zero, or an excuse to drop the attempt."""
    from types import SimpleNamespace

    from bmb_eval.runner import Runner

    store, url, *_ = hub
    agent, op = store.add_agent("attempt"), store.set_operator()
    manifest, _ = _bundle()
    store.add_submission("group", ["a", "b"], "attempt", manifest, family=True, final=False)
    store.add_submission("solo", ["a"], "attempt", manifest, family=False, final=False)
    runner = SimpleNamespace(store=SimpleNamespace(ladder_best=lambda *args: None))
    contract = SimpleNamespace(id="a", version=1, ladder_step=0.05, headline="m",
                               metric=lambda name: SimpleNamespace(goal="max"))
    row = Runner._ladder(runner, {"status": "ok", "headline": "m", "metrics": {"m": None}},
                         contract, "attempt")
    assert row["metrics"] is None and row["improved"] is False
    store.q("UPDATE submissions SET status='queued'")
    store.q("UPDATE submissions SET status='done', result=? WHERE task='a'", (json.dumps(row),))
    part = store.group_view("group")["partial"]
    assert part["datasets"] == {"a": row} and part["pending"] == ["b"]
    assert part["combined_so_far"] is None and part["datasets_scored"] == 0
    assert _req(url, "/v1/submissions/group", agent)[1]["partial"] == part
    views = _req(url, "/v1/operator/submissions?agent=attempt", op)[1]["submissions"]
    by_id = {v["submission_id"]: v for v in views}
    assert by_id["group"]["partial"] == part
    assert by_id["solo"]["result"] == {"status": "error", "headline": "m", "combined": None,
                                      "datasets_scored": 0, "datasets": {"a": row}}
    assert all(r["value"] is None for r in store.all_submissions()["submissions"])
    for value in (0, 0.75):
        other = {**row, "metrics": {"m": value}}
        store.q("UPDATE submissions SET status='done', result=? WHERE task='b'", (json.dumps(other),))
        result = store.group_view("group")["result"]
        assert result["status"] == "ok" and result["datasets_scored"] == 1
        assert result["combined"] == value and result["datasets"] == {"a": row, "b": other}


def test_a_runtime_error_says_the_scoring_machine_has_no_compiler(hub):
    store, url, *_ = hub
    agent = store.add_agent("attempt")
    manifest, _ = _bundle()
    store.add_submission("group", ["a", "b"], "attempt", manifest, family=True, final=False)
    store.q("INSERT INTO submissions(id,task,agent,created,status,manifest_id,split) VALUES "
            "('alone','c','attempt',0,'done','m','validation')")
    failed, timeout = ({"status": "error", "error": EvalError(c).public()}
                       for c in ("predict_runtime_error", "predict_timeout"))
    store.q("UPDATE submissions SET status='done', result=?", (json.dumps(failed),))
    store.q("UPDATE submissions SET result=? WHERE task='b'", (json.dumps(timeout),))
    got = _req(url, "/v1/submissions/group", agent)[1]["result"]["datasets"]
    assert got["a"]["error"] == {"code": "predict_runtime_error", "message": hub_mod.RUNTIME_ERROR}
    assert got["b"] == timeout
    assert _req(url, "/v1/submissions/alone", agent)[1]["result"] == got["a"]


def test_attempt_manifest_is_operator_only_and_independent_of_results(hub):
    store, url, *_ = hub
    agent, op = store.add_agent("attempt"), store.set_operator()
    manifest, _ = _bundle()
    mid = store.add_submission("group", ["a", "b"], "attempt", manifest, family=True, final=False)
    store.add_submission("solo", ["c"], "attempt", manifest, family=False, final=False)
    store.q("UPDATE submissions SET status='queued'")
    store.request_final("solo")
    store.add_submission("reg", ["d"], "attempt", manifest, family=False, final=True)
    store.q("UPDATE submissions SET status='registered' WHERE id='reg'")
    result = json.dumps({"status": "ok", "headline": "test_metric", "metrics": {"test_metric": 0}})
    store.q("UPDATE submissions SET status='done', result=? WHERE id='group-a'", (result,))
    path = "/v1/operator/submissions?agent=attempt"
    assert _req(url, path, agent)[0] == 401
    views = {v["submission_id"]: v for v in _req(url, path, op)[1]["submissions"]}
    assert set(views) == {"group", "solo", "reg"}  # no test split
    assert views["group"]["manifest_id"] == views["solo"]["manifest_id"] == mid
    assert "manifest_id" not in views["reg"]
    group = _req(url, "/v1/submissions/group", agent)[1]
    assert "manifest_id" not in group and group["partial"]["combined_so_far"] == 0
    assert views["group"] == {**group, "created": views["group"]["created"], "manifest_id": mid}
    assert "manifest_id" not in _req(url, "/v1/submissions/solo", agent)[1]
    assert all("manifest_id" not in r for r in _req(url, "/v1/operator/submissions/all", op)[1]["submissions"])
    store.q("UPDATE submissions SET status='done', result=? WHERE id='group-b'", (result,))
    done = next(v for v in store.agent_submissions("attempt") if v["submission_id"] == "group")
    assert done["manifest_id"] == mid and done["result"]["combined"] == 0


def test_attempt_manifest_omitted_on_ambiguity(tmp_path):
    store = hub_mod.HubStore(tmp_path / "hub_state")
    manifest, _ = _bundle()
    mid = store.add_submission("group", ["a", "b"], "attempt", manifest, family=True, final=False)
    assert store.agent_submissions("attempt") == []
    store.q("UPDATE submissions SET status='assigned' WHERE task='a'")
    for status in ("uploading", "uploading_final", "registered", "unknown"):
        store.q("UPDATE submissions SET status=? WHERE task='b'", (status,))
        assert "manifest_id" not in store.agent_submissions("attempt")[0]
    store.q("UPDATE submissions SET status='queued' WHERE task='b'")
    for bad in ("a" * 64, "A" * 64, "a" * 63, "a" * 64 + "\n"):
        store.q("UPDATE submissions SET manifest_id=? WHERE task='b'", (bad,))
        assert "manifest_id" not in store.agent_submissions("attempt")[0]
        if bad != "a" * 64:
            store.q("UPDATE submissions SET manifest_id=?", (bad,))
            assert "manifest_id" not in store.agent_submissions("attempt")[0]
        store.q("UPDATE submissions SET manifest_id=?", (mid,))
    assert store.agent_submissions("attempt")[0]["manifest_id"] == mid
    store.q("UPDATE submissions SET task='a' WHERE id='group-b'")
    assert "manifest_id" not in store.agent_submissions("attempt")[0]
    store.q("UPDATE submissions SET task='b' WHERE id='group-b'")
    store.add_submission("group", ["c"], "attempt", manifest, family=False, final=False)
    store.q("UPDATE submissions SET status='queued' WHERE id='group'")
    assert "manifest_id" not in store.agent_submissions("attempt")[0]


def test_concurrent_polls_never_get_the_same_job(hub):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    manifest, _ = _bundle()
    for i in range(60):
        store.add_submission(f"s{i:02d}", ["t"], "a1", manifest, family=False, final=False)
    store.q("UPDATE submissions SET status='queued'")
    got, lock = [], threading.Lock()

    def poll():
        while True:
            code, job = _req(url, "/v1/node/next", NODE_SECRET)
            if code == 204:
                return
            with lock:
                got.append(job["submission_id"])

    threads = [threading.Thread(target=poll) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(got) == [f"s{i:02d}" for i in range(60)]          # each job exactly once
    assert store.q("SELECT COUNT(*) FROM submissions WHERE status='assigned' AND node_id='node_1'",
                   one=True)[0] == 60


def test_links_are_signed_at_commit_not_at_hand_out(signing_hub):
    store, url, blobs, handler = signing_hub
    _serve_tasks(store, "t")
    token = store.add_agent("a1")
    manifest, contents = _bundle(n_files=40)
    _upload(blobs, contents)
    sid = _req(url, "/v1/tasks/t/submissions", token, {"manifest": manifest})[1]["submission_id"]
    assert blobs.signatures == []                          # nothing signed for an upload in progress
    _req(url, f"/v1/submissions/{sid}/commit", token, {})
    _drain(handler.presigner)
    assert sorted(blobs.signatures) == sorted(contents)   # each distinct file, once, at commit
    signed_at_commit = len(blobs.signatures)
    code, job = _req(url, "/v1/node/next", NODE_SECRET)
    assert code == 200 and len(blobs.signatures) == signed_at_commit   # the hand-out only looked up
    assert job["downloads"] == {sha: blobs.links[("a1", sha)] for sha in contents}

    # Not signed ahead (say the hub restarted): the hand-out still works, signing what's missing.
    sid2 = _req(url, "/v1/tasks/t/submissions", token, {"manifest": manifest})[1]["submission_id"]
    store.q("UPDATE submissions SET status='queued' WHERE id=?", (sid2,))
    blobs.links.clear()
    code, job = _req(url, "/v1/node/next", NODE_SECRET)
    assert code == 200 and job["submission_id"] == sid2 and set(job["downloads"]) == set(contents)
    assert len(blobs.signatures) == 2 * signed_at_commit


def test_final_candidates_are_not_signed_until_their_final_is_queued(signing_hub):
    store, url, blobs, handler = signing_hub
    _serve_tasks(store, "t")
    token = store.add_agent("a1")
    manifest, contents = _bundle()
    _upload(blobs, contents)
    sid = _req(url, "/v1/tasks/t/submissions", token,
               {"manifest": manifest, "final_candidate": True})[1]["submission_id"]
    _req(url, f"/v1/submissions/{sid}/commit", token, {})
    handler.presigner.sweep()
    _drain(handler.presigner)
    assert blobs.signatures == []
    store.request_final(sid)
    handler.presigner.sweep()                              # what serve runs every minute
    _drain(handler.presigner)
    assert sorted(blobs.signatures) == sorted(contents)


def test_presigner_renews_links_of_jobs_that_wait():
    """A link reused at hand-out keeps at least URL_REUSE_MIN; links of a job that waits in
    the queue are renewed before they get that close, so the hand-out never signs."""
    pytest.importorskip("google.cloud.storage")
    g = object.__new__(hub_mod.GCSBlobs)
    g._signed, g._signed_lock = {}, threading.Lock()
    calls = []
    g._sign = lambda agent, sha, method: calls.append(sha) or f"https://s/{sha}/{len(calls)}"
    manifest, contents = _bundle()

    class Store:
        def q(self, sql, args=(), one=False):
            return [("a1", manifest_id(manifest))]

        def manifest(self, mid):
            return manifest

    p = hub_mod.Presigner(Store(), g)
    p.sweep()
    _drain(p)
    assert len(calls) == len(contents)
    p.sweep()                                              # checked within RENEW_S: nothing to do
    _drain(p)
    assert len(calls) == len(contents)
    sha = next(iter(contents))
    first = g.signed("a1", sha)["url"]
    # Later: one link has under 2 * RENEW_S of reuse left, the others plenty.
    until, url = g._signed[("a1", sha)]
    g._signed[("a1", sha)] = (time.time() + hub_mod.RENEW_S, url)
    p._checked.clear()                                     # RENEW_S has passed
    p.sweep()
    _drain(p)
    assert len(calls) == len(contents) + 1 and g.signed("a1", sha)["url"] != first
    left = g._signed[("a1", sha)][0] - time.time()
    assert left > 2 * hub_mod.RENEW_S                      # good past the next check
    # A link past its reuse window is never handed out as it is.
    g._signed[("a1", sha)] = (time.time() - 1, url)
    assert g.signed("a1", sha) is None


def test_abandoned_uploads_are_dropped_and_never_counted(hub):
    store, url, blobs, _ = hub
    _serve_tasks(store, "t")
    token = store.add_agent("a1", evaluations=1)
    old_m, _ = _bundle(tag="old")
    new_m, contents = _bundle(tag="new")
    _upload(blobs, contents)
    for i in range(3):        # a client that kept timing out and retrying: never committed
        assert _req(url, "/v1/tasks/t/submissions", token, {"manifest": old_m})[0] == 201
    _req(url, "/v1/tasks/t/submissions", token, {"manifest": old_m, "final_candidate": True})
    assert store.budget("a1") == (1, 0)                    # uncommitted uploads spend nothing
    store.q("UPDATE submissions SET created = created - ?", (hub_mod.ABANDON_S + 60,))
    sid = _req(url, "/v1/tasks/t/submissions", token, {"manifest": new_m})[1]["submission_id"]
    assert store.drop_abandoned() == 4
    assert [r[0] for r in store.q("SELECT id FROM submissions")] == [sid]   # the fresh one stays
    assert [r[0] for r in store.q("SELECT id FROM manifests")] == [manifest_id(new_m)]
    assert _req(url, f"/v1/submissions/{sid}/commit", token, {})[0] == 202
    assert store.budget("a1") == (1, 1)
    store.q("UPDATE submissions SET created = created - ?", (hub_mod.ABANDON_S + 60,))
    assert store.drop_abandoned() == 0                     # committed work is never dropped
    assert store.q("SELECT status FROM submissions WHERE id=?", (sid,), one=True)[0] == "queued"


def test_older_hub_db_moves_manifests_out_once(tmp_path):
    """A hub.db from before the manifests table: every row its own copy of the manifest.
    They move to one row per bundle; ids, hand-outs and finals work as before."""
    h = tmp_path / "hub"
    h.mkdir()
    db = sqlite3.connect(h / "hub.db")
    db.execute("CREATE TABLE agents (name TEXT PRIMARY KEY, token_sha256 TEXT NOT NULL, eval_budget INTEGER, "
               "kind TEXT NOT NULL DEFAULT 'agent')")
    db.execute("CREATE TABLE submissions (id TEXT PRIMARY KEY, task TEXT NOT NULL, agent TEXT NOT NULL, "
               "created REAL NOT NULL, status TEXT NOT NULL, node_id TEXT, result TEXT, manifest TEXT NOT NULL, "
               "split TEXT NOT NULL DEFAULT 'validation', group_id TEXT, kind TEXT NOT NULL DEFAULT 'agent')")
    db.execute("CREATE INDEX submissions_group ON submissions (group_id, split)")
    fam_m, solo_m = _bundle(tag="fam")[0], _bundle(tag="solo")[0]
    ok = json.dumps({"status": "ok", "headline": "r", "metrics": {"r": 0.5}})
    rows = [(f"g-ds{i}", f"ds{i}", "a1", i, "done", None, ok, json.dumps(fam_m), "g") for i in range(5)]
    rows.append(("s", "ds0", "a1", 9, "queued", None, None, json.dumps(solo_m), None))
    db.executemany("INSERT INTO submissions (id, task, agent, created, status, node_id, result, manifest, "
                   "group_id) VALUES (?,?,?,?,?,?,?,?,?)", rows)
    db.commit()
    db.close()

    store = hub_mod.HubStore(h)
    assert "manifest" not in hub_mod._columns(sqlite3.connect(h / "hub.db"), "submissions")
    assert sorted(r[0] for r in store.q("SELECT id FROM manifests")) == sorted(
        [manifest_id(fam_m), manifest_id(solo_m)])
    assert store.q("SELECT COUNT(*) FROM submissions WHERE manifest_id=?", (manifest_id(fam_m),),
                   one=True)[0] == 5
    assert store.manifest(store.q("SELECT manifest_id FROM submissions WHERE id='s'", one=True)[0]) == solo_m
    assert store.group_view("g")["status"] == "done"
    assert [(v["submission_id"], v["manifest_id"]) for v in store.agent_submissions("a1")] == [
        ("g", manifest_id(fam_m)), ("s", manifest_id(solo_m))]
    fid = store.request_final("g-ds2")
    assert store.q("SELECT manifest_id FROM submissions WHERE id=?", (fid,), one=True)[0] == manifest_id(fam_m)
    assert len(list(h.glob("hub.db.bak-*-manifests"))) == 1          # backed up before the move
    assert sqlite3.connect(next(h.glob("hub.db.bak-*-manifests"))).execute(
        "SELECT COUNT(*) FROM submissions WHERE manifest <> ''").fetchone()[0] == 6
    hub_mod.HubStore(h)                                    # opening again changes nothing
    assert len(list(h.glob("hub.db.bak-*-manifests"))) == 1
    assert store.q("SELECT COUNT(*) FROM manifests", one=True)[0] == 2


def test_reads_are_not_held_up_by_a_write(tmp_path):
    """A request reads while another holds the write lock (WAL, a connection each): on
    2026-10-30 one lock around one connection queued every request behind the slowest."""
    store = hub_mod.HubStore(tmp_path)
    store.add_agent("a1")
    held, release = threading.Event(), threading.Event()

    def writer():
        with store.tx() as db:
            db.execute("UPDATE agents SET eval_budget=5")
            held.set()
            release.wait(10)

    t = threading.Thread(target=writer)
    t.start()
    held.wait(10)
    started = time.time()
    assert store.q("SELECT eval_budget FROM agents", one=True)[0] is None   # the committed state
    assert time.time() - started < 1
    release.set()
    t.join()
    assert store.q("SELECT eval_budget FROM agents", one=True)[0] == 5


# ------------------------------------------------------------------ backups

def test_local_backups_keep_only_the_newest(tmp_path):
    store = hub_mod.HubStore(tmp_path)
    old = []
    for i in range(hub_mod.LOCAL_BACKUPS + 2):
        p = tmp_path / f"hub.db.bak-2026100{i}-old"
        p.write_bytes(b"x")
        os.utime(p, (1000 + i, 1000 + i))
        old.append(p)
    with store._conn() as db:
        new = hub_mod.local_backup(db, tmp_path, "retire-t")
    left = sorted(tmp_path.glob("hub.db.bak-*"))
    assert len(left) == hub_mod.LOCAL_BACKUPS and new in left
    assert set(left) - {new} == set(old[-(hub_mod.LOCAL_BACKUPS - 1):])
    assert sqlite3.connect(new).execute("SELECT COUNT(*) FROM nodes").fetchone() == (0,)


class _Bucket:
    def __init__(self):
        self.objects = {}

    def bucket(self, name):
        outer = self

        class B:
            def blob(self, key):
                class O:
                    def upload_from_string(self, data, content_type=None):
                        outer.objects[f"{name}/{key}"] = data
                return O()
        return B()


def test_offsite_backup_uploads_a_checked_copy(tmp_path):
    store = hub_mod.HubStore(tmp_path)
    store.set_setting("alerts", {"webhook": "https://example.invalid/x"})
    gcs = _Bucket()
    url = hub_mod.offsite_backup(store, "bkt", client=gcs)
    (key, data), = gcs.objects.items()
    assert url == f"gs://{key}" and key.startswith("bkt/hub-backups/hub-") and key.endswith(".db.gz")
    restored = tmp_path / "restored.db"
    restored.write_bytes(gzip.decompress(data))
    db = sqlite3.connect(restored)
    assert db.execute("SELECT value FROM settings WHERE key='alerts'").fetchone()
    assert not (tmp_path / "hub.db.offsite.tmp").exists()
    assert store.setting("last_offsite_backup")["url"] == url
    assert not list(tmp_path.glob("hub.db.bak-*"))          # local copies untouched


def _second_node(store):
    store.q("INSERT INTO nodes (id, secret_sha256, name, created, last_seen, accepting) "
            "VALUES ('node_2', ?, 'n2', 0, NULL, 1)", (hub_mod._h("bmbn_2"),))
    store.q("INSERT INTO node_tasks VALUES ('t', 'node_2', NULL)")


def _queue(store, sid, agent="a1", split="validation", kind="agent"):
    store.add_submission(sid, ["t"], agent, _bundle()[0], family=False, final=False)
    store.q("UPDATE submissions SET status='queued', split=?, kind=? WHERE id=?", (split, kind, sid))


def _take(url, secret, sid):
    code, job = _req(url, "/v1/node/next", secret)
    assert code == 200 and job["submission_id"] == sid
    return tuple(job["used_elsewhere"][k] for k in ("today", "total", "finals"))


def test_a_job_says_what_the_tasks_other_nodes_used(hub):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    _second_node(store)
    one, two = NODE_SECRET, "bmbn_2"
    for a in ("a1", "a2"):
        store.add_agent(a)
    _queue(store, "v1")
    assert _take(url, one, "v1") == (0, 0, 0)
    _queue(store, "v2")
    assert _take(url, one, "v2") == (0, 0, 0)               # a node's own jobs are its own count
    _queue(store, "v3")
    assert _take(url, two, "v3") == (2, 2, 0)
    _queue(store, "other", agent="a2")
    assert _take(url, two, "other") == (0, 0, 0)            # caps are per agent
    # The day is the one a node took the job on, not the one it was submitted on.
    store.q("UPDATE submissions SET created=created-86400 WHERE id='v1'")
    store.q("UPDATE submissions SET assigned=assigned-86400 WHERE id='v2'")
    _queue(store, "v4")
    assert _take(url, two, "v4") == (1, 2, 0)
    # Handed back and taken by the other node: it counts there only.
    assert _req(url, "/v1/node/hello", one, {"accepting": True, "held": ["v2"]})[0] == 200
    assert _take(url, two, "v1") == (0, 1, 0)
    # A refused validation job counts, as on its node; one its node says it didn't count doesn't.
    _req(url, "/v1/node/results/v3", two, {"status": "error", "error": {"code": "quota_exceeded"}})
    _req(url, "/v1/node/results/v4", two, {"status": "error", "error": {"code": "infra_error"}, "counted": False})
    _queue(store, "v5")
    assert _take(url, one, "v5") == (2, 2, 0)               # v1, v3
    # A node that no longer serves the task counts for nothing, as before it had another.
    store.q("DELETE FROM node_tasks WHERE node_id='node_2'")
    _queue(store, "v6")
    assert _take(url, one, "v6") == (0, 0, 0)


def test_other_nodes_finals_are_counted_by_kind_unless_refused(hub):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    _second_node(store)
    store.add_agent("a1")
    results = {"f1": {"status": "ok"}, "f2": {"status": "error", "error": {"code": "predict_timeout"}},
               "f3": {"status": "error", "error": {"code": "final_quota_exceeded"}},
               "f4": {"status": "error", "error": {"code": "bundle_invalid"}}, "f5": None}
    for sid, res in results.items():
        _queue(store, sid, split="test")
        _take(url, NODE_SECRET, sid)
        if res:
            _req(url, f"/v1/node/results/{sid}", NODE_SECRET, res)
    _queue(store, "b1", split="test", kind="baseline")
    assert _take(url, "bmbn_2", "b1") == (0, 0, 0)
    _queue(store, "f6", split="test", agent="a2")
    assert _take(url, "bmbn_2", "f6") == (0, 0, 3)          # f1, f2 and f5, still running
    _queue(store, "b2", split="test", kind="baseline")
    assert _take(url, NODE_SECRET, "b2") == (0, 0, 1)


def test_two_nodes_claiming_at_once_never_both_see_the_last_slot_free(hub):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    _second_node(store)
    store.add_agent("a1")
    for i in range(20):
        _queue(store, f"s{i:02d}")
    seen = {NODE_SECRET: [], "bmbn_2": []}

    def poll(secret):
        while (r := _req(url, "/v1/node/next", secret))[0] == 200:
            seen[secret].append(r[1]["used_elsewhere"]["total"])
    threads = [threading.Thread(target=poll, args=(s,)) for s in seen]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Own jobs before this one + the other node's: each count from 0 to 19 exactly once.
    assert sorted(i + n for got in seen.values() for i, n in enumerate(got)) == list(range(20))


@pytest.mark.parametrize("sealed, order", [(True, ["a0", "b0", "c0", "a1", "b1", "a2"]),
                                           (False, ["a0", "a1", "a2", "b0", "b1", "c0"])])
def test_runs_take_turns_on_a_sealed_node_only(hub, sealed, order):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    if sealed:
        store.q("UPDATE nodes SET confidential='{}' WHERE id='node_1'")
    store.q("INSERT INTO manifests VALUES ('m',?)", (json.dumps({"files": []}),))
    for n, sid in enumerate(["a0", "a1", "a2", "b0", "b1", "c0"]):
        store.q("INSERT INTO submissions(id,task,agent,created,status,manifest_id) VALUES (?,'t',?,?,'queued','m')",
                (sid, sid[0], n))
    got = []
    while (r := _req(url, "/v1/node/next", NODE_SECRET))[0] == 200:
        got.append(r[1]["submission_id"])
    assert got == order


def _silent(store, node, seconds):
    store.q("UPDATE nodes SET last_seen=? WHERE id=?", (time.time() - seconds, node))


def _hello(url, secret, held=(), **kw):
    assert _req(url, "/v1/node/hello", secret, {"accepting": True, "held": list(held), **kw})[0] == 200


@pytest.fixture
def stranded(hub):
    """Two nodes serve t; node_1 took final f1 and went silent. The hub has been up for a day."""
    store, url, _, handler = hub
    _serve_tasks(store, "t")
    _second_node(store)
    store.add_agent("a1")
    handler.started -= 86400
    _queue(store, "f1", split="test")
    _take(url, NODE_SECRET, "f1")
    _silent(store, "node_1", hub_mod.DEAD_NODE_S + 60)
    return store, url, handler


def _row(store, sid):
    return store.q("SELECT status, node_id, result FROM submissions WHERE id=?", (sid,), one=True)


def test_receipt_during_takeover_signing_cancels_the_handout(stranded, monkeypatch):
    store, url, _ = stranded
    real_sign = hub_mod.sign_all

    def finish_during_sign(*args, **kwargs):
        links = real_sign(*args, **kwargs)
        assert _req(url, "/v1/node/results/f1", NODE_SECRET, {"status": "ok"})[0] == 200
        return links

    monkeypatch.setattr(hub_mod, "sign_all", finish_during_sign)
    assert _req(url, "/v1/node/next", "bmbn_2")[0] == 204
    assert _row(store, "f1")[:2] == ("done", "node_1")


def test_claim_delayed_after_authentication_is_not_already_abandoned(hub, monkeypatch):
    from types import SimpleNamespace
    from bmb_eval import sealed_launcher as vm

    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    store.q("UPDATE nodes SET confidential='{}' WHERE id='node_1'")
    _queue(store, "job")
    start = time.time()
    claimed = start + vm.OFFLINE_S + 3
    times = iter([start])
    monkeypatch.setattr(hub_mod, "time", SimpleNamespace(time=lambda: next(times, claimed)))
    _take(url, NODE_SECRET, "job")
    assert store.q("SELECT assigned FROM submissions WHERE id='job'", one=True) == (claimed,)
    assert vm.reclaim(store, claimed + 1) == 0
    assert vm.reclaim(store, claimed + vm.OFFLINE_S) == 0
    assert vm.reclaim(store, claimed + vm.OFFLINE_S + 1) == 1


@pytest.mark.parametrize("rewind", [0, 1])
def test_clock_reversal_during_signing_cannot_duplicate_a_handout(hub, monkeypatch, rewind):
    from types import SimpleNamespace

    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    _queue(store, "job")
    _queue(store, "other")
    now = t = time.time()
    monkeypatch.setattr(hub_mod, "time", SimpleNamespace(time=lambda: now))
    sign = hub_mod.sign_all
    events = []

    def stalled(*args, **kwargs):
        nonlocal now
        links = sign(*args, **kwargs)
        if not events:
            events.append("stalled")
            now = t + 1
            _hello(url, NODE_SECRET)
            assert _row(store, "job") == ("queued", None, None)
            now = t - rewind
            # A repeated or older clock tick cannot recycle the original
            # assignment, but it must not block another eligible submission.
            events.append(_req(url, "/v1/node/next", NODE_SECRET)[1]["submission_id"])
            events.append(_req(url, "/v1/node/next", NODE_SECRET)[0])
        return links

    monkeypatch.setattr(hub_mod, "sign_all", stalled)
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204
    assert events == ["stalled", "other", 204]
    now = t + 2
    _take(url, NODE_SECRET, "job")
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204


def test_delayed_empty_inventory_cannot_release_a_new_job_after_clock_reversal(hub, monkeypatch):
    from types import SimpleNamespace

    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    _queue(store, "fresh")
    t = time.time()
    now = t + 2
    monkeypatch.setattr(hub_mod, "time", SimpleNamespace(time=lambda: now))
    send, events = store.q, []

    def interleave(sql, args=(), one=False):
        nonlocal now
        if sql.startswith("UPDATE submissions SET status='queued'") and not events:
            now = t + 1
            events.append(_take(url, NODE_SECRET, "fresh"))
        return send(sql, args, one)

    monkeypatch.setattr(store, "q", interleave)
    _hello(url, NODE_SECRET, held=[])
    assert len(events) == 1
    now = t + 4
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204
    assert _row(store, "fresh") == ("assigned", "node_1", None)
    _hello(url, NODE_SECRET, held=["fresh"])
    assert _row(store, "fresh") == ("assigned", "node_1", None)


def test_a_recorded_result_is_not_work_even_if_pre_upgrade_state_says_queued(hub):
    from bmb_eval import sealed_launcher

    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    _queue(store, "old")
    store.q("UPDATE nodes SET confidential='{}', last_seen=0 WHERE id='node_1'")
    old = json.dumps({"status": "ok", "from": 1})
    store.q("UPDATE submissions SET result=? WHERE id='old'", (old,))
    assert not sealed_launcher.due(store)
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204
    _req(url, "/v1/node/results/old", NODE_SECRET, {"status": "ok", "from": 2})
    assert _row(store, "old") == ("queued", None, old)  # operator reconciliation, not automatic repair
    _queue(store, "new")
    _take(url, NODE_SECRET, "new")


def test_hello_only_requeues_confirmed_missing_assignments(hub):
    store, url, *_ = hub
    _serve_tasks(store, "t")
    store.add_agent("a1")
    for sid in ("held", "lost"):
        _queue(store, sid)
        _take(url, NODE_SECRET, sid)
    for bad in ({}, {"held": None}, {"held": "held"}, {"held": ["held", 1]}, {"held": [""]},
                {"held": [" "]}, {"held": ["bad/id"]}, {"held": ["x" * 129]}):
        assert _req(url, "/v1/node/hello", NODE_SECRET, {"accepting": True, **bad})[0] == 200
        assert _row(store, "lost") == ("assigned", "node_1", None)
    # A large inventory cannot rely on the SQLite host-parameter limit.
    held = ["held"] + [f"job-{i}" for i in range(2000)]
    _hello(url, NODE_SECRET, held=held)
    assert _row(store, "held") == ("assigned", "node_1", None)
    assert _row(store, "lost") == ("queued", None, None)
    _take(url, NODE_SECRET, "lost")
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204


@pytest.mark.parametrize("event", ["result", "new_node", "new_claim", "heartbeat", "new_inventory"])
def test_recovery_cannot_undo_a_newer_event(hub, monkeypatch, event):
    """Commit another handler's write just before the recovery write."""
    from bmb_eval import sealed_launcher

    store, url, *_ = hub
    _serve_tasks(store, "t")
    _second_node(store)
    store.add_agent("a1")
    _queue(store, "job")
    _take(url, NODE_SECRET, "job")
    if event == "heartbeat":
        store.q("UPDATE nodes SET confidential='{}', last_seen=0 WHERE id='node_1'")
    write, events = store.q, []

    def interleave(sql, args=(), one=False):
        if "UPDATE submissions SET status='queued'" in sql and not events:
            events.append(event)
            if event == "result":
                assert _req(url, "/v1/node/results/job", NODE_SECRET, {"status": "ok"})[0] == 200
            elif event == "new_node":
                write("UPDATE submissions SET node_id='node_2' WHERE id='job'")
            elif event == "new_claim":
                write("UPDATE submissions SET assigned=? WHERE id='job'", (time.time() + 1,))
            else:
                _hello(url, NODE_SECRET, held=["job"])
        return write(sql, args, one)

    monkeypatch.setattr(store, "q", interleave)
    if event == "heartbeat":
        assert sealed_launcher.reclaim(store) == 0
    else:
        _hello(url, NODE_SECRET)
    assert events == [event]
    state, owner, result = _row(store, "job")
    assert owner == ("node_2" if event == "new_node" else "node_1")
    if event == "result":
        assert state == "done" and json.loads(result) == {"status": "ok"}
    else:
        assert state == "assigned" and result is None
    assert _req(url, "/v1/node/next", NODE_SECRET)[0] == 204


def test_a_dead_nodes_job_moves_and_its_late_result_is_ignored(stranded):
    store, url, _ = stranded
    assert _take(url, "bmbn_2", "f1") == (0, 0, 0)          # no longer counted on node_1
    # node_1 returns, still holding it: it stays where it is, is handed to nobody, counts once.
    _hello(url, NODE_SECRET, held=["f1"])
    assert _row(store, "f1")[:2] == ("assigned", "node_2")
    for secret in (NODE_SECRET, "bmbn_2"):
        assert _req(url, "/v1/node/next", secret)[0] == 204
    _req(url, "/v1/node/results/f1", "bmbn_2", {"status": "ok", "from": 2})
    assert _req(url, "/v1/node/results/f1", NODE_SECRET, {"status": "ok", "from": 1})[0] == 200
    status, node, result = _row(store, "f1")
    assert (status, node, json.loads(result)["from"]) == ("done", "node_2", 2)
    _queue(store, "f2", split="test")
    assert _take(url, NODE_SECRET, "f2") == (0, 0, 1)


def test_a_returned_nodes_result_stands_if_it_is_first(stranded):
    store, url, _ = stranded
    _take(url, "bmbn_2", "f1")
    _req(url, "/v1/node/results/f1", NODE_SECRET, {"status": "ok", "from": 1})
    _hello(url, "bmbn_2", held=["f1"])
    _req(url, "/v1/node/results/f1", "bmbn_2", {"status": "ok", "from": 2})
    _hello(url, "bmbn_2")
    status, node, result = _row(store, "f1")
    assert (status, node, json.loads(result)["from"]) == ("done", "node_1", 1)
    assert _req(url, "/v1/node/next", "bmbn_2")[0] == 204


@pytest.mark.parametrize("why", ["checked in", "hub just started", "blocked", "not accepting", "not asked for",
                                 "sealed name", "sealed data"])
def test_a_job_stays_with_its_node(stranded, why):
    store, url, handler = stranded
    path = "/v1/node/next"
    if why == "checked in":
        _silent(store, "node_1", hub_mod.DEAD_NODE_S - 60)
    elif why == "hub just started":
        handler.started = time.time()
    elif why == "blocked":
        _hello(url, "bmbn_2", blocked={"t": "not approved"})
    elif why == "not accepting":
        _hello(url, "bmbn_2", accepting=False)
    elif why == "not asked for":
        path += "?tasks=u"
    else:
        sealed = "name='sealed-x'" if why == "sealed name" else "confidential='{}'"
        store.q(f"UPDATE nodes SET {sealed} WHERE id='node_1'")
    assert _req(url, path, "bmbn_2")[0] == 204
    assert _row(store, "f1")[:2] == ("assigned", "node_1")


def test_a_one_node_tasks_job_waits_for_its_node(stranded):
    store, url, _ = stranded
    store.q("UPDATE node_tasks SET task='u' WHERE node_id='node_2'")
    assert _req(url, "/v1/node/next", "bmbn_2")[0] == 204
    assert _row(store, "f1")[:2] == ("assigned", "node_1")


def test_a_dead_nodes_family_moves_together(stranded):
    store, url, _ = stranded
    for n in ("node_1", "node_2"):
        store.q("INSERT INTO node_tasks VALUES ('u', ?, NULL)", (n,))
    store.add_submission("fam", ["u"], "a1", _bundle()[0], family=True, final=False)
    store.q("UPDATE submissions SET status='assigned', node_id='node_1', split='test' WHERE group_id='fam'")
    code, job = _req(url, "/v1/node/next", "bmbn_2")
    assert code == 200 and job["siblings"] == 1
