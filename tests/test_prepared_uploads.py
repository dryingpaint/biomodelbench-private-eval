"""The opt-in runner finish path, with fake Hub replies and no network."""
import io
import json
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock
from urllib.error import URLError

import pytest

from bmb_eval import client
from bmb_eval.client import Client, UploadSession


@pytest.fixture
def bundle(tmp_path):
    d = tmp_path / "bundle"
    d.mkdir()
    (d / "predict.py").write_bytes(b"p")
    (d / "predict.py").chmod(0o755)
    (d / "weights").mkdir()
    (d / "weights" / "model").write_bytes(b"data")
    return d


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(client.urllib.request, "urlopen", lambda *a, **k: pytest.fail("network"))
    monkeypatch.setattr(client.time, "sleep", lambda _: None)


def reply(**payload):
    return io.BytesIO(json.dumps(payload).encode())


def plan(manifest, base="https://storage", auth=False):
    return [dict(sha256=f["sha256"], size=f["size"], method="PUT", auth=auth,
                 url=f"{base}/{f['sha256']}", headers={"Content-Type": "application/octet-stream"})
            for f in manifest["files"]]


def test_reuse_is_local_not_a_cache_of_hub_decisions_or_credentials(bundle, monkeypatch):
    real = client.manifest_for
    expected = real(bundle)
    hashes, posts, puts = [], [], []

    def urlopen(req, timeout):
        if req.method == "PUT":
            payload = req.data.read()
            puts.append((req.full_url, req.get_header("Authorization"), payload))
            assert int(req.get_header("Content-length")) == len(payload)
            assert req.get_header("Content-type") == "application/octet-stream"
            return reply(ok=True)
        if req.full_url.endswith("/commit"):
            status = "registered" if posts[-1] else "pending"
            return reply(submission_id=f"sid-{len(posts)}", status=status)
        body = json.loads(req.data)
        assert body["manifest"] == expected
        posts.append(body["final_candidate"])
        if len(posts) == 1:
            todo = plan(expected, "https://one", auth=True)
        elif len(posts) == 2:
            todo = plan(expected, "https://two", auth=True)[:1]
        elif len(posts) == 3:
            todo = plan(expected, "https://signed")[:1] * 2
        else:
            todo = []
        return reply(submission_id=f"sid-{len(posts)}", uploads=todo)

    monkeypatch.setattr(client, "manifest_for", lambda d: hashes.append(d) or real(d))
    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    one, two = Client("https://one", "first"), Client("https://two", "second")
    with UploadSession() as uploads:
        one.submit_async("val", bundle, uploads=uploads)
        two.register_final("final", str(bundle), uploads=uploads)
        two.submit_async("other", bundle, uploads=uploads)
        one.register_final("held", bundle, uploads=uploads)
        assert hashes == [bundle]
    assert posts == [False, True, False, True]
    assert sorted((url.split("/")[2], auth, data) for url, auth, data in puts) == [
        ("one", "Bearer first", b"data"), ("one", "Bearer first", b"p"),
        ("signed", None, b"p"), ("signed", None, b"p"), ("two", "Bearer second", b"p")]
    with pytest.raises(RuntimeError, match="not active"):
        one.submit_async("closed", bundle, uploads=uploads)
    with UploadSession() as fresh:
        one.submit_async("new", bundle, uploads=fresh)
    one.submit_async("legacy", bundle)
    one.register_final("legacy", bundle)
    assert hashes == [bundle] * 4


def test_routes_share_one_hash_and_bounded_overlapping_puts(bundle, monkeypatch):
    for i in range(75):
        (bundle / str(i)).write_text(str(i))
    real = client.manifest_for
    lock, starts, first_pair = Lock(), Barrier(2), Barrier(2)
    hashes, puts = [], []
    active = peak = 0

    def urlopen(req, timeout):
        nonlocal active, peak
        if req.method == "PUT":
            with lock:
                puts.append(req.full_url)
                active += 1
                peak = max(peak, active)
                pair = len(puts) <= 2
            if pair:
                first_pair.wait(timeout=5)
            with lock:
                active -= 1
            return reply(ok=True)
        if req.full_url.endswith("/commit"):
            return reply(submission_id="s", status="done")
        starts.wait(timeout=5)
        return reply(submission_id="s", uploads=plan(json.loads(req.data)["manifest"]))

    monkeypatch.setattr(client, "manifest_for", lambda d: hashes.append(d) or real(d))
    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    hub = Client("https://hub", "token")
    with UploadSession(2) as uploads, ThreadPoolExecutor(2) as routes:
        results = list(routes.map(lambda t: hub.submit_async(t, bundle, uploads=uploads), ("a", "b")))
    assert all(r["status"] == "done" for r in results)
    assert hashes == [bundle]
    assert peak == 2 and len(puts) == 154 and len(set(puts)) == 77


def test_plain_submit_sends_files_in_parallel_and_retries_each(bundle, monkeypatch):
    together, lock, tries = Barrier(2), Lock(), {}

    def urlopen(req, timeout):
        if req.method == "PUT":
            with lock:
                n = tries[req.full_url] = tries.get(req.full_url, 0) + 1
            if n == 1:
                together.wait(timeout=5)       # broken unless both files are being sent at once
                raise URLError("reset")
            req.data.read()
            return reply(ok=True)
        if req.full_url.endswith("/commit"):
            assert sorted(tries.values()) == [2, 2]
            return reply(submission_id="s", status="pending")
        return reply(submission_id="s", uploads=plan(json.loads(req.data)["manifest"]))

    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    assert Client("https://hub", "token").submit_async("val", bundle)["status"] == "pending"


@pytest.mark.parametrize("change", ["chmod", "rewrite", "replace", "remove", "add",
                                    "symlink", "directory_link", "root_link", "fifo"])
def test_changed_tree_is_not_submitted(bundle, monkeypatch, change):
    calls = []

    def request(*args, **kwargs):
        calls.append(args[1])
        return {"error": {"code": "budget_exhausted"}}

    hub = Client("https://hub", "token")
    monkeypatch.setattr(hub, "_req", request)
    with UploadSession() as uploads:
        assert "error" in hub.submit_async("val", bundle, uploads=uploads)
        path = bundle / "weights" / "model"
        before = path.stat()
        if change == "chmod":
            path.chmod(0o755)
        elif change in ("rewrite", "replace"):
            if change == "replace":
                path.rename(bundle.parent / "old")
            path.write_bytes(b"same")
            os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        elif change == "remove":
            path.unlink()
        elif change == "add":
            (bundle / "more").touch()
        elif change == "fifo":
            os.mkfifo(bundle / "fifo")
        else:
            target = {"symlink": path, "directory_link": path.parent, "root_link": bundle}[change]
            actual = target.rename(bundle.parent / "old")
            target.symlink_to(actual)
        with pytest.raises(ValueError, match="bundle"):
            hub.register_final("final", bundle, uploads=uploads)
    assert calls == ["/v1/tasks/val/submissions"]


@pytest.mark.parametrize("when", ["hashing", "planning", "uploading"])
def test_metadata_that_moves_without_a_change_is_not_a_change(bundle, monkeypatch, when):
    """A network drive can report a chmod's ctime late."""
    (bundle / "__pycache__").mkdir()
    (bundle / "__pycache__" / "a.pyc").write_bytes(b"not sent")
    (bundle / "empty").touch()
    real, sent = client.manifest_for, []

    def move():
        for p in bundle.rglob("*"):
            s = p.stat()
            os.utime(p, ns=(s.st_atime_ns, s.st_mtime_ns + 1))

    def manifest(d):
        m = real(d)
        if when == "hashing":
            move()
        return m

    def urlopen(req, timeout):
        if req.method == "PUT":
            sent.append(req.data.read())
            if when == "uploading":
                move()
            return reply(ok=True)
        if req.full_url.endswith("/commit"):
            return reply(submission_id="s", status="pending")
        if when == "planning":
            move()
        return reply(submission_id="s", uploads=plan(json.loads(req.data)["manifest"]))

    monkeypatch.setattr(client, "manifest_for", manifest)
    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    with UploadSession(1) as uploads:
        assert Client("https://hub", "t").submit_async("val", bundle, uploads=uploads)["status"] == "pending"
    assert sorted(sent) == [b"", b"data", b"p"]


def test_an_empty_file_that_grew_is_a_change(bundle, monkeypatch):
    (bundle / "empty").touch()
    with UploadSession() as uploads:
        uploads._prepare(bundle)
        (bundle / "empty").write_bytes(b"x")
        with pytest.raises(ValueError, match="bundle"):
            uploads._prepare(bundle)


@pytest.mark.parametrize("when", ["hashing", "planning", "uploading", "no_puts"])
def test_changes_in_flight_never_commit(bundle, monkeypatch, when):
    real = client.manifest_for
    path = bundle / "predict.py"

    def manifest(d):
        m = real(d)
        if when == "hashing":
            path.write_bytes(b"new")
        return m

    def urlopen(req, timeout):
        if req.method == "PUT":
            assert when == "uploading"
            path.write_bytes(b"new")
            return reply(ok=True)
        assert when != "hashing" and not req.full_url.endswith("/commit")
        if when in ("planning", "no_puts"):
            path.write_bytes(b"new")
        todo = [] if when == "no_puts" else plan(json.loads(req.data)["manifest"])[:1]
        return reply(submission_id="s", uploads=todo)

    monkeypatch.setattr(client, "manifest_for", manifest)
    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    with UploadSession() as uploads, pytest.raises(ValueError, match="bundle"):
        Client("https://hub", "t").submit_async("val", bundle, uploads=uploads)


def test_put_and_commit_retry_but_not_creation(bundle, monkeypatch):
    calls = []
    lost = True

    def urlopen(req, timeout):
        action = "put" if req.method == "PUT" else req.full_url.rsplit("/", 1)[1]
        calls.append(action)
        if action == "submissions":
            if lost:
                raise URLError("ambiguous create")
            return reply(submission_id="s", uploads=plan(json.loads(req.data)["manifest"])[:1])
        if action == "put":
            assert req.data.read() == b"p"  # retries start with a fresh stream
        if calls.count(action) == 1:
            raise OSError("transient")
        return reply(submission_id="s", status="pending")

    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    hub = Client("https://hub", "t")
    with UploadSession() as uploads:
        with pytest.raises(URLError):
            hub.submit_async("val", bundle, uploads=uploads)
        assert calls == ["submissions"]
        lost = False
        assert hub.submit_async("val", bundle, retries=2, uploads=uploads)["status"] == "pending"
    assert calls == ["submissions", "submissions", "put", "put", "commit", "commit"]


def test_failed_route_stops_scheduling_and_drains_inflight_puts(bundle, monkeypatch):
    failed, sibling, release, drained = Event(), Event(), Event(), Event()
    scheduled, sent = [], []

    class Pool(ThreadPoolExecutor):
        def submit(self, *args, **kwargs):
            f = super().submit(*args, **kwargs)
            scheduled.append(f)
            f.add_done_callback(lambda done: failed.set() if done.exception() else None)
            return f

    def urlopen(req, timeout):
        if req.method == "POST":
            assert not req.full_url.endswith("/commit")
            return reply(submission_id="s", uploads=plan(json.loads(req.data)["manifest"]) * 50)
        sent.append(req.full_url)
        if req.data.read() == b"p":
            assert sibling.wait(5)
            raise OSError("failed PUT")
        sibling.set()
        assert release.wait(5)
        drained.set()
        return reply(ok=True)

    monkeypatch.setattr(client, "ThreadPoolExecutor", Pool)
    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    hub = Client("https://hub", "t")
    with UploadSession(2) as uploads, ThreadPoolExecutor(1) as caller:
        future = caller.submit(hub.submit_async, "val", bundle, retries=1, uploads=uploads)
        assert failed.wait(5)
        assert not future.done()
        release.set()
        with pytest.raises(OSError, match="failed PUT"):
            future.result(timeout=5)
        assert drained.is_set() and len(scheduled) == len(sent) == 2


@pytest.mark.parametrize("bad", [{"size": 0}, {"size": True}, {"sha256": "0" * 64},
                                 {"path": "../escape"}, {"method": "POST"}, {"auth": "false"},
                                 {"headers": {"Authorization": "unexpected"}},
                                 {"headers": {"Content-Type": None}}, {"headers": {"Content-Length": "0"}},
                                 {"url": "https://storage:bad/put"}, {"url": "https://storage/put\n"},
                                 {"url": "http://other-storage/put"}, {"url": "https://user@storage/put"},
                                 {"auth": True}, {"url": "file:///tmp/target"}])
def test_reject_entire_bad_plan_before_sending_anything(bundle, monkeypatch, bad):
    hub = Client("https://hub", "secret")

    def request(method, path, body, attempts):
        up = plan(body["manifest"])[0]
        return {"submission_id": "s", "uploads": [up, {**up, **bad}]}

    monkeypatch.setattr(hub, "_req", request)
    with UploadSession() as uploads, pytest.raises(ValueError, match="upload"):
        hub.submit_async("val", bundle, uploads=uploads)


@pytest.mark.parametrize("receipt", [{"submission_id": "other", "status": "pending"},
                                     {"submission_id": "s", "status": "registered"},
                                     {"submission_id": "s", "status": "done", "error": {}}])
def test_mismatching_commit_is_not_a_receipt(bundle, monkeypatch, receipt):
    hub = Client("https://hub", "secret")
    replies = iter([{"submission_id": "s", "uploads": []}, receipt])
    monkeypatch.setattr(hub, "_req", lambda *a, **k: next(replies))
    with UploadSession() as uploads, pytest.raises(ValueError, match="receipt"):
        hub.submit_async("val", bundle, uploads=uploads)


def test_failed_preparation_cannot_silently_pick_new_bundle(bundle):
    client = Client("https://hub", "token")
    link = bundle / "link"
    link.symlink_to(bundle / "weights")
    with UploadSession() as uploads:
        with pytest.raises(ValueError, match="regular files"):
            client.submit_async("val", bundle, uploads=uploads)
        link.unlink()
        with pytest.raises(ValueError, match="previously failed"):
            client.register_final("final", bundle, uploads=uploads)


@pytest.mark.parametrize("workers", [0, -1, 1.5, True])
def test_invalid_worker_limit_rejected(workers):
    with pytest.raises(ValueError, match="max_workers"):
        UploadSession(workers)
