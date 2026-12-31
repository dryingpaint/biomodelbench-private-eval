"""All storage, timeouts, provider metadata and handoff confirmations are simulated."""
import base64
import hashlib
import subprocess
from http.client import HTTPResponse
from io import BytesIO
from types import SimpleNamespace

import pytest

from bmb_eval import enable_publication as ep
from bmb_eval.sealed_shards import MANIFEST_SUFFIX

PROJECT, REGION, HUB, CODE = "test-project", "zone", "https://test.invalid", "TEST-TEST-TEST"
NAMESPACE = hashlib.sha256(("bmb-stream:" + CODE).encode()).hexdigest()[:16]
BUCKET = f"gs://{PROJECT}-bmb-s-{NAMESPACE}"
URI = f"{BUCKET}/bmb/{ep.TASK}{MANIFEST_SUFFIX}"
CONF = dict(upload_only=True, pilot_task=ep.TASK, bundle_format=3)


def state(version):
    if not version:
        return {}
    return dict(hub=HUB, project=PROJECT, node_id="test", secret="fake", region=REGION,
                stream_resources={ep.TASK: dict(namespace=NAMESPACE, project=PROJECT, region=REGION)},
                stream_created={ep.TASK: ["ring", "key", "bucket", "pool"]},
                tasks={ep.TASK: dict(code=CODE, version=version)})


def prepare(prior, *, conf=CONF, release=lambda: True, yes=False, confirm="yes"):
    return ep.prepare(prior, HUB, PROJECT, REGION, CODE, conf, release, yes, lambda _: confirm)


def md5(body):
    return base64.b64encode(hashlib.md5(body, usedforsecurity=False).digest()).decode()


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(ep.subprocess, "run", lambda *a, **kw: pytest.fail("unexpected cloud call"))


def test_real_store_issues_secret_only_on_first_activation(tmp_path, monkeypatch):
    from bmb_eval import hub

    monkeypatch.setattr(hub.secrets, "token_hex", lambda n: "a" * (n * 2))
    monkeypatch.setattr(hub.secrets, "token_urlsafe", lambda n: "A" * 43)
    store = hub.HubStore(tmp_path)
    store.set_setting("sealed_pilot:" + ep.TASK, CONF)
    store.q("INSERT INTO enrollments(code,task,files,created,version) VALUES (?,?,'{}',0,7)",
            (CODE, ep.TASK))
    first = store.activate(CODE, None, "fixture", isolated=True)
    ep.verify_activation(first, {}, existing=False)
    again = store.activate(CODE, store.node(first["secret"]), "fixture", isolated=True)
    ep.verify_activation(again, first, existing=True)
    assert "secret" not in again and first["node_id"] == again["node_id"]
    with pytest.raises(SystemExit, match="Do not retry"):
        ep.verify_activation(again, {"node_id": "node_ffffffffffff"}, existing=True)
    with pytest.raises(KeyError):
        store.activate(CODE, None, "fixture", isolated=True)


@pytest.mark.parametrize("body, size, status, extra", [
    (b'{"ok":true}', 11, 200, ""),
    (b'{"ok":true}', 25, 200, ""),
    (b'{"ok":true}', 5000, 200, ""),
    (b'{"ok":true}', 11, 201, ""),
    (b'{"ok":true}', 11, 200, "Content-Length: 11\r\n"),
    (b'{"ok":false,"ok":true}', 22, 200, ""),
    (b'{"ok":true}' + b" " * 502, 513, 200, ""),
    (b'{"ok":true}', None, 200, ""),
    (b'{"ok":true}', 11, 200, "Transfer-Encoding: chunked\r\n"),
    (b'null', 4, 200, ""),
    (b'\xff', 1, 200, ""),
])
def test_strict_ack_framing(body, size, status, extra):
    from bmb_eval import node

    length = "" if size is None else f"Content-Length: {size}\r\n"
    header = f"HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\n{length}{extra}\r\n"
    r = HTTPResponse(SimpleNamespace(makefile=lambda *a: BytesIO(header.encode() + body)))
    r.begin()
    with r:
        if status == 200 and not extra and size == 11:
            ep.verify_notification(node._read_ack(r))
        else:
            with pytest.raises(node.HubError):
                node._read_ack(r)


def test_ambiguous_receipts_cannot_erase_marker_or_prior_confirmation(tmp_path):
    marker = ep.Intent.start(tmp_path, 10)
    with pytest.raises(SystemExit, match="Do not retry"):
        ep.Intent.start(tmp_path, 11)
    old = tmp_path / "enable-v7-20.confirmed"
    old.write_text("previous")
    with pytest.raises(SystemExit, match="Do not retry"):
        marker.complete(20)
    assert old.read_text() == "previous"
    with pytest.raises(SystemExit, match="Do not retry"):
        ep.require_clear(tmp_path)
    marker.path.write_text("tampered")
    with pytest.raises(SystemExit, match="Do not retry"):
        marker.complete(21)
    assert not (tmp_path / "enable-v7-21.confirmed").exists()


@pytest.mark.parametrize("version", [None, 6, 7])
@pytest.mark.parametrize("mode", ["ok", "competing", "lost_ack", "lost_readback", "bad_readback",
                                  "same_generation", "stale_approval", "stale_after_write"])
def test_one_manifest_conditional_cutover(tmp_path, monkeypatch, version, mode):
    old = 9007199254740995 if version else 0
    path = tmp_path / "manifest.enc"
    path.write_bytes(b"generated encrypted object")
    live = [old, b"prior"]
    copies = []

    def storage(project, *args):
        assert project == PROJECT
        if args[0] == "objects":
            assert args == ("objects", "describe", URI, "--raw", "--format=value(generation,md5Hash)")
            assert live[0], "a first installation must not look up nonexistent objects"
            if copies and mode == "lost_readback":
                raise SystemExit(ep.STOP)
            content = b"different" if copies and mode == "bad_readback" else live[1]
            generation = old if copies and mode == "same_generation" else live[0]
            return f"{generation}\t{md5(content)}\n".encode()
        assert args == ("cp", str(path), URI, f"--if-generation-match={old}",
                        f"--content-md5={md5(path.read_bytes())}")
        copies.append(True)
        if mode == "competing":
            live[:] = [55, b"competing"]
        if live[0] != old:
            raise SystemExit(ep.STOP)
        live[:] = [old + 1, path.read_bytes()]
        if mode == "lost_ack":
            raise SystemExit(ep.STOP)

    def release():
        return mode != "stale_approval" and not (copies and mode == "stale_after_write")

    monkeypatch.setattr(ep, "_storage", storage)
    publish = prepare(state(version), release=release)
    if mode == "ok":
        publish.recheck()
        publish.publish(path, URI)
    else:
        with pytest.raises(SystemExit, match="Do not retry"):
            publish.publish(path, URI)
    if mode == "stale_approval":
        assert not copies and live == [old, b"prior"]
    else:
        assert len(copies) == 1 and live[1] == (b"competing" if mode == "competing" else path.read_bytes())


@pytest.mark.parametrize("response", [b"", None, b"0", b"not-found", b"19\t", b"19.1",
                                      b"0\t" + b"A" * 22 + b"==", b"1" * 128, b"19\tbad",
                                      b"9223372036854775808\t" + b"A" * 22 + b"=="])
def test_unknown_predecessor_never_falls_back_to_create(monkeypatch, response):
    monkeypatch.setattr(ep, "_storage", lambda *a: response)
    with pytest.raises(SystemExit, match="Do not retry"):
        prepare(state(7))


@pytest.mark.parametrize("field", ["hub", "node_id", "project", "region", "tasks", "secret",
                                   "stream_created", "stream_resources"])
def test_partial_existing_installation_refused(field):
    incomplete = state(7)
    del incomplete[field]
    with pytest.raises(SystemExit, match="Do not retry"):
        prepare(incomplete)


@pytest.mark.parametrize("created", [["bucket"], "garbage bucket", ["ring", "key", "bucket", "bucket"],
                                     ["ring", "key", "bucket", "pool", "unexpected"]])
def test_incomplete_journal_is_not_an_exclusive_create(created):
    previous = state(7)
    previous["stream_created"][ep.TASK] = created
    with pytest.raises(SystemExit, match="Do not retry"):
        prepare(previous)


@pytest.mark.parametrize("kw", [dict(yes=True), dict(confirm="no"),
                                dict(conf=dict(CONF, upload_only=False)),
                                dict(conf=dict(CONF, upload_only=1)),
                                dict(conf=dict(CONF, bundle_format=3.0)),
                                dict(conf=dict(CONF, shared_enable_v6=True)),
                                dict(conf=dict(CONF, pilot_project="project"))])
def test_operator_and_partner_approval_required(kw):
    with pytest.raises(SystemExit, match="Nothing was uploaded"):
        prepare(state(6), **kw)


@pytest.mark.parametrize("failure", ["404", "403", "412", "timeout", "absent_cli"])
@pytest.mark.parametrize("verb", ["objects", "cp"])
def test_no_retry_no_diagnostics(monkeypatch, failure, verb):
    calls = []
    def run(command, **kw):
        calls.append(command)
        assert command == ["gcloud", "storage", verb, "--quiet", "--project", PROJECT]
        assert kw["env"]["CLOUDSDK_STORAGE_MAX_RETRIES"] == "0"
        assert kw["stderr"] == subprocess.DEVNULL and kw["timeout"] == 180
        if failure == "timeout":
            raise subprocess.TimeoutExpired("private", 180)
        if failure == "absent_cli":
            raise OSError("private")
        return SimpleNamespace(returncode=1, stdout=b"private", stderr=f"{failure} private")
    monkeypatch.setattr(ep.subprocess, "run", run)
    with pytest.raises(SystemExit) as error:
        ep._storage(PROJECT, verb)
    assert str(error.value) == ep.STOP and len(calls) == 1
