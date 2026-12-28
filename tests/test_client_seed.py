"""Operator-only finish reuse through the real urllib stack with no sockets."""
import hashlib
import io
import json
import urllib.request
from email.message import Message
from types import SimpleNamespace
from urllib.response import addinfourl

import pytest

from bmb_eval import client
from bmb_eval.client import Client, UploadSession

HUB = "https://hub.test"
SEED = HUB + "/v1/operator/finish-reuse"
SOURCE, TARGET, OP = "source-secret", "target-secret", "operator-secret"
LEGACY = {"error": {"code": "not_found", "message": "No such endpoint."}}
MIB = 1 << 20


@pytest.fixture
def bundle(tmp_path):
    path = tmp_path / "bundle"
    path.mkdir()
    (path / "predict.py").write_bytes(b"small")
    (path / "model").write_bytes(b"w" * MIB)
    return path


@pytest.fixture(autouse=True)
def hub(monkeypatch):
    hub = SimpleNamespace(calls=[], respond=lambda req: pytest.fail("unexpected request"))

    def open_http(self, connection, req, **kwargs):
        hub.calls.append(req)
        return hub.respond(req)

    monkeypatch.setattr(urllib.request.AbstractHTTPHandler, "do_open", open_http)
    monkeypatch.setattr(urllib.request, "getproxies", lambda: {})
    monkeypatch.setattr(urllib.request, "_opener", None)
    monkeypatch.setattr(client.time, "sleep", lambda _: pytest.fail("retry"))
    return hub


def reply(req, obj, status=200):
    headers = Message()
    if status == 302:
        headers["Location"] = "https://elsewhere.test"
    raw = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
    response = addinfourl(io.BytesIO(raw), headers, req.full_url, status)
    response.msg = "offline"
    return response


@pytest.mark.parametrize("legacy", [False, True])
def test_seed_then_obey_target_plan_with_one_manifest(bundle, monkeypatch, hub, legacy):
    original = client.manifest_for
    manifest = original(bundle)
    hashes, storage = [], {}
    monkeypatch.setattr(client, "manifest_for", lambda path: hashes.append(path) or original(path))
    monkeypatch.chdir(bundle.parent)

    def respond(req):
        auth = req.get_header("Authorization")
        if req.method == "PUT":  # fake signed GCS URL: two isolated object prefixes
            assert auth is None
            storage[req.full_url] = req.data.read()
            return reply(req, {})
        if req.full_url == SEED:
            if legacy:
                return reply(req, LEGACY, 404)
            model = next(f["sha256"] for f in manifest["files"] if f["path"] == "model")
            storage[f"https://gcs.test/b/{model}"] = storage[f"https://gcs.test/a/{model}"]
            return reply(req, {"copied": 1})
        sid = {f"Bearer {SOURCE}": "a", f"Bearer {TARGET}": "b"}[auth]
        if req.full_url.endswith("/commit"):
            return reply(req, {"submission_id": sid, "status": "registered"})
        assert json.loads(req.data) == {"manifest": manifest, "final_candidate": True}
        plan = []
        for f in manifest["files"]:
            url = f"https://gcs.test/{sid}/{f['sha256']}"
            if url not in storage:
                plan.append({"url": url, "size": f["size"], "sha256": f["sha256"]})
        return reply(req, {"submission_id": sid, "uploads": plan})

    hub.respond = respond
    op = Client(HUB, OP, timeout=10)
    with UploadSession() as uploads:
        a = Client(HUB, SOURCE).register_final("first", bundle, uploads=uploads)
        copied = op.seed_finish(a["submission_id"], SOURCE, TARGET, "second",
                                bundle.relative_to(bundle.parent), uploads=uploads)
        b = Client(HUB, TARGET).register_final("second", bundle, uploads=uploads)
    assert b == {"submission_id": "b", "status": "registered"}
    assert hashes == [bundle] and copied == (0 if legacy else 1)
    assert sum(req.method == "PUT" for req in hub.calls) == (4 if legacy else 3)
    assert len(storage) == 4
    for f in manifest["files"]:
        assert storage[f"https://gcs.test/b/{f['sha256']}"] == (bundle / f["path"]).read_bytes()
    seed, = (req for req in hub.calls if req.full_url == SEED)
    assert seed.method == "POST" and seed.timeout == 120 and op.timeout == 10
    assert seed.get_header("Authorization") == f"Bearer {OP}"
    assert json.loads(seed.data) == {
        "source_id": "a", "source_key": hashlib.sha256(SOURCE.encode()).hexdigest(),
        "target_key": hashlib.sha256(TARGET.encode()).hexdigest(),
        "route": "second", "manifest": manifest}
    for req in hub.calls:
        assert req is seed or req.get_header("Authorization") != f"Bearer {OP}"
        for token in (OP, SOURCE, TARGET):
            assert token not in req.full_url
            if req.method == "POST":
                assert token.encode() not in (req.data or b"")


def test_threshold_is_per_file_not_total(bundle, hub):
    (bundle / "model").write_bytes(b"w" * (MIB - 1))
    with UploadSession() as uploads:
        assert Client(HUB, OP).seed_finish("a", SOURCE, TARGET, "b", bundle, uploads=uploads) == 0
    assert not hub.calls


@pytest.mark.parametrize("count", [0, 128])
def test_copy_count_boundaries_and_longer_timeout(bundle, hub, count, monkeypatch):
    original, attempts = Client._req, []

    def request(self, *args, **kwargs):
        attempts.append(kwargs.get("attempts"))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Client, "_req", request)
    hub.respond = lambda req: reply(req, {"copied": count})
    with UploadSession() as uploads:
        op = Client(HUB, OP, timeout=180)
        assert op.seed_finish("a", SOURCE, TARGET, "b", bundle, uploads=uploads) == count
    assert attempts == [1] and [req.timeout for req in hub.calls] == [180]


@pytest.mark.parametrize("status,body", [
    (200, None), (200, []), (200, {}), (200, {"copied": True}), (200, {"copied": -1}),
    (200, {"copied": 129}), (200, {"copied": 1.0}), (200, {"copied": "1"}),
    (200, {"copied": 1, "error": None}), (200, {"copied": 1, "extra": OP}),
    (200, b'{"copied": 900, "copied": 1}'), (200, b'{"copied":'), (200, LEGACY),
    (202, {"copied": 1}), (302, {"copied": 1}), (401, LEGACY), (404, {"copied": 0}),
    (404, {"error": {"code": "not_found", "message": "No such submission."}}),
    (404, {**LEGACY, "extra": SOURCE}), (404, {"error": {**LEGACY["error"], "extra": TARGET}}),
    (503, LEGACY), (503, {"copied": 1}), (503, b"unavailable"), (None, None),
])
def test_uncertain_or_refused_seed_never_replayed_or_echoed(bundle, hub, status, body):
    def respond(req):
        if status is None:
            raise TimeoutError(f"{OP} {SOURCE} {TARGET}")
        return reply(req, body, status)

    hub.respond = respond
    with UploadSession() as uploads, pytest.raises(RuntimeError) as error:
        Client(HUB, OP).seed_finish("a", SOURCE, TARGET, "b", bundle, uploads=uploads)
    assert str(error.value) == "Hub finish reuse failed"
    assert error.value.__context__ is None
    assert [(req.method, req.full_url) for req in hub.calls] == [("POST", SEED)]


@pytest.mark.parametrize("when", ["before", "during", "legacy"])
def test_seed_revalidates_all_files_even_without_any_puts(bundle, hub, when):
    def respond(req):
        (bundle / "predict.py").write_bytes(b"changed")
        return reply(req, LEGACY, 404) if when == "legacy" else reply(req, {"copied": 1})

    hub.respond = respond
    with UploadSession() as uploads:
        uploads._prepare(bundle)
        if when == "before":
            (bundle / "model").write_bytes(b"changed")
        with pytest.raises(ValueError, match="bundle changed"):
            Client(HUB, OP).seed_finish("a", SOURCE, TARGET, "b", bundle, uploads=uploads)
    assert len(hub.calls) == (0 if when == "before" else 1)
