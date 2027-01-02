"""In-memory provider SDK and HTTP doubles. No account, network, CLI, or real writes."""
import base64
from contextlib import nullcontext
import hashlib
import socket
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, quote, urlsplit

import pytest

import test_enable_cloud_observe as metadata

evidence, record, api = metadata.evidence, metadata.record, metadata.api
kit, now, gen = metadata.kit, metadata.now, metadata.gen
PROVIDER = kit.POOL + "/providers/attestation"
OP = PROVIDER + "/operations/op-100"
IAM = "https://iam.googleapis.com/v1/"
RUN = "https://run.googleapis.com/v2/"
SEED = b"synthetic opaque accounting"
STOP = (ValueError, KeyError, TypeError, TimeoutError)


@pytest.fixture
def cloud(api, monkeypatch):
    # api makes the source checkout importable and forbids sockets and subprocesses.
    from deploy.confidential.enable import invocation, provider_io as io, request
    from test_enable_invocation import sample

    policy, job, execution, env = sample(now - 60)
    cfg = dict(metadata.cfg, seed_sha256=kit.sha(SEED), digest=request.DIGEST,
               source=request.SOURCE)
    raw = kit.canonical(cfg)
    review = dict(api.review, manifest_sha256=kit.sha(raw), image=kit.IMAGE + request.DIGEST,
                  source=kit.REPO + request.SOURCE)
    history = api.rows["history"].pop("items")
    api.rows["carrier"].update(
        size=str(len(raw)), md5Hash=base64.b64encode(
            hashlib.md5(raw, usedforsecurity=False).digest()).decode())
    live = api.rows["providers"][metadata.PROVIDERS][0]
    new = kit.condition(request.DIGEST)
    output = {"@type": "type.googleapis.com/google.iam.v1.WorkloadIdentityPoolProvider",
              "name": PROVIDER, "attributeCondition": new}
    done = dict(name=OP, done=True, response=output)
    f = SimpleNamespace(policy=policy, job=job, env=env, execution=execution, old=live,
                        cfg=cfg, raw=raw, review=review, done=done, responses=[done],
                        http=[], reads=[], writes=[], guards=[], sleeps=[], faults={},
                        status=200, body=None, provider=None, io=io)
    monkeypatch.setattr(io, "time", SimpleNamespace(time=lambda: now, sleep=f.sleeps.append))

    def rpc(method, url, *, params, json, timeout, allow_redirects, stream):
        assert 0 < timeout <= 5 and allow_redirects is False and stream is True
        f.http.append((method, url))
        if method == "PATCH":
            assert url == IAM + PROVIDER
            assert params == {"fields": "name,done,error,response", "updateMask": "attributeCondition"}
            assert json == {"name": PROVIDER, "attributeCondition": new}
            f.writes.append("condition")
            if f.faults.get("lost_patch"):
                raise TimeoutError
            value = f.responses.pop(0)
            live["attributeCondition"] = new
        else:
            assert method == "GET" and json is None
            if url == IAM + OP:
                assert params == {"fields": "name,done,error,response"}
                value = f.responses.pop(0)
            elif url in {RUN + job["name"], RUN + execution["name"]}:
                assert params == {}
                value = job if url == RUN + job["name"] else execution
            elif f.body is None:
                value = api.get(url, params)
            else:
                value = {}

        def read(size, *, decode_content):
            assert size == 65537 and decode_content is True
            return (kit.canonical(value) if f.body is None else f.body)[:size]

        return nullcontext(SimpleNamespace(status_code=f.status, raw=SimpleNamespace(read=read)))

    fresh = {}

    def get_blob(name, *, if_generation_match, timeout, retry):
        assert name in (kit.OBJECT, kit.SEED) and 0 < timeout <= 5 and retry is None
        generation = int(cfg["seed_generation"] if name == kit.SEED else gen)
        assert if_generation_match == generation
        assert name == kit.SEED or f.writes[0] == "manifest"
        original = SEED if name == kit.SEED else f.raw
        meta = SimpleNamespace(name=name, generation=generation, metageneration=1,
                               size=len(original), content_encoding=None)
        vars(meta).update(f.faults.get("meta", {}))

        def download(**kwargs):
            assert kwargs == dict(raw_download=True, if_generation_match=generation,
                                  if_metageneration_match=1, checksum="auto", timeout=timeout,
                                  retry=None)
            f.reads.append(name)
            if f.faults.get("retired") == name:
                raise ValueError("object is no longer current")
            return f.faults.get(name, original)

        # Calling download_as_bytes on returned metadata can select an archived
        # generation via its mediaLink. Require a fresh unversioned reference.
        fresh[name] = download
        meta.download_as_bytes = lambda **kw: pytest.fail("used versioned metadata for body")
        return meta

    def blob(name):
        if name in fresh:
            return SimpleNamespace(download_as_bytes=fresh.pop(name))
        assert name == kit.OBJECT
        target = SimpleNamespace()

        def upload(data, **kwargs):
            assert data == f.raw and target.metadata == api.rows["carrier"]["metadata"]
            assert kwargs == dict(content_type="application/json", if_generation_match=0,
                                  checksum="md5", timeout=5, retry=None)
            f.writes.append("manifest")
            target.generation = int(gen)
            api.rows["history"]["items"] = history
            if f.faults.get("lost_upload"):
                raise TimeoutError

        target.upload_from_string = upload
        return target

    def bucket(name):
        assert name == kit.BUCKET
        return SimpleNamespace(get_blob=get_blob, blob=blob)

    def guard():
        f.guards.append(len(f.http))
        if f.faults.get("revoke") == len(f.guards):
            raise ValueError("withdrawn")
        return True

    session = SimpleNamespace(request=rpc)
    p = io.Provider(session, SimpleNamespace(bucket=bucket, _bucket_metadata_cache=None, _http=session), env)
    f.provider, f.guard = p, guard
    f.inspect = lambda stage: p.inspect(cfg, raw, review, None if stage == "upload" else gen, stage)
    f.create = lambda prior: p.create(raw, review, prior, guard)
    f.replace = lambda prior: p.replace(prior, guard)
    f.invocation = lambda: invocation.verify(policy, job, execution, env, now=now)
    return f


def prepared(f):
    first = f.inspect("upload")
    assert f.create(first) == gen
    second = f.inspect("condition")
    assert second == first and f.writes == ["manifest"]
    return second


@pytest.mark.parametrize("lost", [False, True])
def test_storage_sdk_real_blob_live_preconditions_only(cloud, monkeypatch, lost):
    """Pinned Bucket, Blob and multipart encoder, with no SDK client or network."""
    monkeypatch.setattr(socket, "has_ipv6", False)  # disable urllib3's import-time bind probe
    storage = pytest.importorskip("google.cloud.storage")
    f = cloud
    objects = [(kit.SEED, SEED, f.cfg["seed_generation"]), (kit.OBJECT, f.raw, gen)]
    client = Mock(spec=["_http", "_connection", "bucket", "_get_resource"])
    client._bucket_metadata_cache = None
    client._connection = SimpleNamespace(API_BASE_URL="https://offline.invalid", user_agent="fake")
    client.bucket.return_value = storage.Bucket(client, kit.BUCKET)
    client._get_resource.side_effect = [
        dict(name=name, size=str(len(data)), generation=generation, metageneration="1",
             mediaLink="https://archive.invalid/old-generation") for name, data, generation in objects
    ]

    def send(method, url, **kwargs):
        assert method == "POST" and urlsplit(url).netloc == "offline.invalid"
        assert parse_qs(urlsplit(url).query) == {"ifGenerationMatch": ["0"],
                                                 "uploadType": ["multipart"]}
        assert f.raw in kwargs["data"] and b'"v7-generation"' in kwargs["data"]
        assert b'"wrapped-generation"' in kwargs["data"] and kwargs["timeout"] == 5
        if lost:
            raise TimeoutError
        return SimpleNamespace(status_code=200, headers={}, json=lambda: {"generation": gen})

    upload = Mock(side_effect=send)

    def request(method, url, **kwargs):
        route = upload if method == "POST" else f.provider._http.request
        return route(method, url, **kwargs)

    client._http = SimpleNamespace(request=request)
    downloads = []

    def download(http, out, url, *args, **kwargs):
        name, data, generation = objects[len(downloads)]
        assert http is client._http and urlsplit(url).netloc == "offline.invalid"
        assert urlsplit(url).path.endswith("/" + quote(name, safe=""))
        params = parse_qs(urlsplit(url).query)
        assert params["ifGenerationMatch"] == [generation] and "generation" not in params
        assert params["ifMetagenerationMatch"] == ["1"] and kwargs["retry"] is None
        downloads.append(name)
        out.write(data)

    monkeypatch.setattr(storage.Blob, "_do_download", Mock(side_effect=download))
    with pytest.raises(ValueError):
        f.io.Provider(f.provider._http, client, f.env)
    provider = f.io.Provider(client._http, client, f.env)
    before = provider.inspect(f.cfg, f.raw, f.review, None, "upload")
    if lost:
        with pytest.raises(TimeoutError):
            provider.create(f.raw, f.review, before, f.guard)
        with pytest.raises(STOP):
            provider.create(f.raw, f.review, before, f.guard)
    else:
        assert provider.create(f.raw, f.review, before, f.guard) == gen
    upload.assert_called_once()
    assert downloads == ([kit.SEED] if lost else [kit.SEED, kit.OBJECT])
    for call, (_, _, generation) in zip(client._get_resource.call_args_list, objects):
        assert call.kwargs["retry"] is None
        assert str(call.kwargs["query_params"]["ifGenerationMatch"]) == generation


def test_no_sdk_replay_or_redirect(cloud, monkeypatch):
    """Drive the real session down to a local send double, with an inert identity."""
    from deploy.confidential.enable import owner_job

    monkeypatch.setattr(socket, "has_ipv6", False)
    pytest.importorskip("google.auth.transport.requests")
    from requests import Response, Session

    identity = SimpleNamespace(before_request=Mock(), refresh=Mock(side_effect=AssertionError))
    response = Response()
    send = Mock(return_value=response)
    monkeypatch.setattr(Session, "send", send)
    with owner_job._session(identity) as session:
        assert session.trust_env is False
        for method, url, status in [
            ("POST", metadata.BUCKET, 307), ("POST", metadata.BUCKET, 308),
            ("GET", RUN + cloud.job["name"], 401), ("PATCH", IAM + PROVIDER, 503)
        ]:
            response.status_code = status
            assert session.request(method, url, allow_redirects=True) is response
            assert send.call_count == 1 and send.call_args.kwargs["allow_redirects"] is False
            assert session.get_adapter(url).max_retries.total == 0
            send.reset_mock()
        for url in ["http://storage.googleapis.com/", "https://storage.googleapis.com.invalid/",
                    "https://iam.googleapis.com:444/", "https://not-allowed.invalid/"]:
            with pytest.raises(ValueError):
                session.request("GET", url)
        assert not send.called and not identity.refresh.called
        assert identity.before_request.call_count == 4


@pytest.mark.parametrize("name", [
    "STORAGE_EMULATOR_HOST", "CLOUD_STORAGE_EMULATOR_HOST", "GOOGLE_API_USE_MTLS_ENDPOINT",
    "GOOGLE_CLOUD_UNIVERSE_DOMAIN", "GOOGLE_CLOUD_STORAGE_API_ENDPOINT", "GCE_METADATA_ROOT",
    "GOOGLE_APPLICATION_CREDENTIALS",
])
def test_session_alternate_routing_refused(cloud, name):
    from deploy.confidential.enable import owner_job

    owner_job._environment(cloud.env)
    with pytest.raises(ValueError):
        owner_job._environment(dict(cloud.env, **{name: "invalid"}))


@pytest.mark.parametrize("mode", ["immediate", "pending", "empty"])
def test_once_end_to_end(cloud, mode):
    f = cloud
    assert f.provider.invocation(f.policy) == f.invocation()
    assert f.http == [("GET", RUN + row["name"]) for row in (f.execution, f.job)]
    if mode == "pending":
        f.responses[:0] = [dict(name=OP), dict(name=OP, done=False)]
    if mode == "empty":
        f.done["response"] = {"@type": "type.googleapis.com/google.protobuf.Empty"}
    prior = prepared(f)
    f.replace(prior)
    current = f.inspect("verify")
    assert current == [f.old] and prior != current and not f.responses
    assert f.sleeps == ([2, 2] if mode == "pending" else [])
    assert f.http[f.guards[0] - 1] == ("GET", metadata.POOL + "/providers")
    assert f.http[f.guards[1] - 1] == ("GET", metadata.POOL + "/providers")
    assert f.http[f.guards[1]] == ("PATCH", IAM + PROVIDER)
    assert f.reads == [kit.SEED, kit.OBJECT, kit.SEED, kit.OBJECT, kit.SEED, kit.OBJECT]
    with pytest.raises(STOP):
        f.create(prior)
    with pytest.raises(STOP):
        f.replace(prior)
    assert f.writes == ["manifest", "condition"]


@pytest.mark.parametrize("status,body", [
    (204, b"{}"), (302, b"{}"), (403, b"{}"), (503, b"{}"), (200, b""), (200, b"null"),
    (200, b'{"a":1,"a":2}'), (200, b'{"oops":NaN}'), (200, b"{}" + b" " * 65535),
], ids=["no-content", "redirect", "denied", "unavailable", "empty", "null", "duplicate", "nan",
        "over-limit"])
def test_http_refusal(cloud, status, body):
    cloud.status, cloud.body = status, body
    with pytest.raises(STOP):
        cloud.provider.get(metadata.POOL, {"fields": "name,state,disabled"})
    assert not cloud.writes


@pytest.mark.parametrize("url", [
    "https://example.invalid", metadata.POOL + "-other", metadata.BUCKET + "-other",
    metadata.OBJECTS + "/unknown", IAM + PROVIDER + "/operations/invalid/other",
], ids=["host", "pool", "bucket", "object", "operation"])
def test_never_request_foreign_metadata(cloud, url):
    cloud.body = b"{}"
    with pytest.raises(STOP):
        cloud.provider.get(url, {})
    assert not cloud.http


@pytest.mark.parametrize("which", ["job", "execution", "media"])
def test_scope_boundaries(cloud, which):
    cloud.body = b"{}"
    if which == "media":
        url = metadata.OBJECTS + "/" + quote(kit.SHARDS, safe="")
        params = {"alt": "media"}
    else:
        url = RUN + getattr(cloud, which)["name"] + "-other"
        params = {}
    with pytest.raises(STOP):
        cloud.provider.get(url, params)
    assert not cloud.http


@pytest.mark.parametrize("change", [
    {"generation": 1}, {"size": 0}, {"size": 64 * 1024 * 1024 + 1},
    {"name": kit.WRAPPED}, {"content_encoding": "gzip"}, {"metageneration": None},
])
def test_seed_metadata_first(cloud, change):
    cloud.faults["meta"] = change
    with pytest.raises(STOP):
        cloud.inspect("upload")
    assert not cloud.reads and not cloud.writes


def test_changed_seed_same_length(cloud):
    cloud.faults[kit.SEED] = bytes(len(SEED))
    with pytest.raises(STOP):
        cloud.inspect("upload")
    assert cloud.reads == [kit.SEED] and not cloud.writes


@pytest.mark.parametrize("deleted", [kit.OBJECT, kit.SEED], ids=["manifest", "seed"])
def test_replaced_after_metadata(cloud, deleted):
    cloud.faults["retired"] = deleted
    with pytest.raises(STOP):
        cloud.create(cloud.inspect("upload"))
    assert cloud.writes == (["manifest"] if deleted == kit.OBJECT else [])


@pytest.mark.parametrize("invalid", [None, 17, False, "", "001", "-1", "18446744073709551616"])
def test_no_unpinned_seed_or_current_version(cloud, invalid):
    cloud.cfg["seed_generation"] = invalid
    with pytest.raises(STOP):
        cloud.inspect("upload")
    assert not cloud.reads and not cloud.writes


@pytest.mark.parametrize("payload", [b"", b"{}", b"x" * 1025])
def test_no_manifest_write_without_reviewed_bytes(cloud, payload):
    before = cloud.inspect("upload")
    with pytest.raises(STOP):
        cloud.provider.create(payload, cloud.review, before, cloud.guard)
    assert not cloud.guards and not cloud.writes


@pytest.mark.parametrize("fault", ["seed", "manifest", "version", "history", "approval"])
def test_condition_requires_fresh_object_and_policy_evidence(cloud, api, fault):
    prior = cloud.inspect("upload")
    assert cloud.create(prior) == gen
    if fault == "seed":
        cloud.faults[kit.SEED] = bytes(len(SEED))
    elif fault == "manifest":
        cloud.faults[kit.OBJECT] = bytes(len(cloud.raw))
    elif fault == "version":
        api.rows["wrapped"]["generation"] = "321"
    elif fault == "history":
        api.rows["deleted"]["nextPageToken"] = "incomplete"
    else:
        cloud.old["disabled"] = True
    with pytest.raises(STOP):
        cloud.inspect("condition")
    assert cloud.writes == ["manifest"]


def test_completing_operation_cannot_stand_in_for_post_edit_observation(cloud):
    prior = prepared(cloud)
    cloud.replace(prior)
    cloud.old["attributeCondition"] = kit.condition(kit.OLD)
    with pytest.raises(STOP):
        cloud.inspect("verify")
    assert cloud.writes == ["manifest", "condition"]


@pytest.mark.parametrize("fault", ["wrong-caller", "changed-job", "other-execution", "retry"])
def test_recheck_exact_execution(cloud, fault):
    cloud.provider.invocation(cloud.policy)
    if fault == "wrong-caller":
        cloud.execution["creator"] = "other@example.invalid"
    elif fault == "changed-job":
        cloud.job["generation"] = "28"
    elif fault == "other-execution":
        cloud.job["executionCount"] = 2
    else:
        cloud.env["CLOUD_RUN_TASK_ATTEMPT"] = "1"
    with pytest.raises(STOP):
        cloud.provider.invocation(cloud.policy)
    assert not cloud.writes and not cloud.reads


@pytest.mark.parametrize("fault", ["lost_upload", "bad_read", "revoke", "changed"])
def test_failed_create_never_allows_condition_or_retry(cloud, fault):
    prior = cloud.inspect("upload")
    if fault == "bad_read":
        cloud.faults[kit.OBJECT] = bytes(len(cloud.raw))
    elif fault == "changed":
        cloud.old["disabled"] = True
    else:
        cloud.faults[fault] = 1
    with pytest.raises(STOP):
        cloud.create(prior)
    cloud.faults.clear()
    cloud.old.pop("disabled", None)
    with pytest.raises(STOP):
        cloud.create(prior)
    with pytest.raises(STOP):
        cloud.replace(prior)
    assert cloud.writes == (["manifest"] if fault in ("lost_upload", "bad_read") else [])


def test_no_condition_on_missing_readback(cloud):
    first = cloud.inspect("upload")
    assert cloud.create(first) == gen
    with pytest.raises(STOP):
        cloud.replace(first)
    assert cloud.writes == ["manifest"]


@pytest.mark.parametrize("fault", ["lost_patch", "revoke", "stale", "cancel_poll"])
def test_lost_or_withdrawn_condition(cloud, fault):
    prior = prepared(cloud)
    if fault == "stale":
        cloud.old["disabled"] = True
    elif fault == "lost_patch":
        cloud.faults[fault] = True
    else:
        cloud.faults["revoke"] = len(cloud.guards) + (2 if fault == "cancel_poll" else 1)
    with pytest.raises(STOP):
        cloud.replace(prior)
    cloud.faults.clear()
    cloud.old.pop("disabled", None)
    with pytest.raises(STOP):
        cloud.replace(prior)
    assert cloud.writes == (["manifest", "condition"]
                            if fault in ("lost_patch", "cancel_poll") else ["manifest"])


@pytest.mark.parametrize("operation", [
    {"name": OP, "error": {}}, {"name": OP, "done": True}, {"name": OP, "done": 0},
    {"name": OP, "response": {}}, {"name": OP, "done": True, "response": {"name": PROVIDER}},
    {"name": OP + "/x"}, {"name": "outside"}, {"name": OP, "done": True, "response": {
        "@type": "type.googleapis.com/google.iam.v1.WorkloadIdentityPoolProvider",
        "name": PROVIDER, "attributeCondition": kit.condition(kit.OLD)}},
])
def test_bad_provider_operation_cannot_be_repeated(cloud, operation):
    prior = prepared(cloud)
    cloud.responses = [operation]
    with pytest.raises(STOP):
        cloud.replace(prior)
    with pytest.raises(STOP):
        cloud.replace(prior)
    assert cloud.writes == ["manifest", "condition"]
    assert ("GET", IAM + OP) not in cloud.http


@pytest.mark.parametrize("mode", ["changed", "timeout"])
def test_poll_only_original_operation_and_stop(cloud, mode):
    prior = prepared(cloud)
    cloud.responses = ([dict(name=OP)] * 11 if mode == "timeout"
                       else [dict(name=OP), dict(cloud.done, name=OP + "2")])
    with pytest.raises(STOP):
        cloud.replace(prior)
    assert cloud.writes == ["manifest", "condition"] and not cloud.responses
    assert cloud.http.count(("GET", IAM + OP)) == len(cloud.sleeps) == (
        10 if mode == "timeout" else 1)


@pytest.mark.parametrize("fault,expected", [
    ("ok", 2), ("withdrawn", 0), ("second-run", 1), ("stale", 1),
    ("ambiguous", 2), ("unconfirmed", 2), ("missing-ack", 2), ("foreign-ack", 2),
])
def test_owner_receipt_requires_verified_provider_and_delivery(cloud, monkeypatch, fault, expected):
    """Real owner state machine + Provider. No CLI, SDK, signed files, or real sleeps."""
    from deploy.confidential.enable import owner_job as owner, request

    f = cloud
    elapsed = 0

    def sleep(delay):
        nonlocal elapsed
        elapsed += delay
        assert elapsed <= 40

    clock = SimpleNamespace(time=lambda: now + elapsed, monotonic=lambda: elapsed, sleep=sleep)
    monkeypatch.setattr(owner, "time", clock)
    monkeypatch.setattr(f.io, "time", clock)
    policy = kit.canonical(f.policy)
    review_hash, seed_hash = kit.sha(kit.canonical(f.review)), f.cfg["seed_sha256"]
    ready = dict(schema="enable-job-ready/v1", policy_sha256=kit.sha(policy), project=kit.PROJECT,
                 job=f.env["CLOUD_RUN_JOB"], from_digest=kit.OLD, digest=request.DIGEST,
                 source=request.SOURCE, proof=request.PROOF, package=kit.V7, slots=5,
                 clearance_sha256="3" * 64, checked_at=now - 65, expires_at=f.policy["expires_at"])
    docs = {"reviewer/policy.json": policy, "reviewer/ready.json": kit.canonical(ready)}
    fields = dict(generation=f.cfg["generation"], review_sha256=review_hash)

    def records(mail, review, seed, timer):
        assert (review, seed) == (review_hash, seed_hash)
        return f.raw, f.cfg, f.review

    monkeypatch.setattr(owner, "_records", records)  # only the verified evidence boundary

    def create(name, data):
        assert name not in docs
        docs[name] = data
        if name == "owner/approval.json":
            pulse = dict(**fields, checked_at=now, expires_at=f.review["expires_at"])
            docs["bmb/lease.json"] = kit.canonical(dict(pulse, schema="enable-owner-window/v1"))
            docs["reviewer/lease.json"] = kit.canonical(dict(
                pulse, schema="enable-independent-window/v1", approval_sha256=kit.sha(data),
                seed_sha256=seed_hash))
        if name == "owner/bound.json" and fault == "withdrawn":
            docs["reviewer/withdrawn.json"] = b"{}"
        if name == "owner/started.json":
            if fault == "second-run":
                f.job["executionCount"] += 1
            if fault == "stale":
                sleep(15)
        if name == "owner/completion.json" and fault != "missing-ack":
            docs["bmb/ack.json"] = kit.canonical(dict(
                fields, schema="enable-owner-delivered/v1",
                receipt_sha256=kit.sha(b"other" if fault == "foreign-ack" else data)))
        return True

    def read(name, optional=False):
        return docs.get(name) if optional else docs[name]

    mail = SimpleNamespace(create=create, read=read)
    f.responses.insert(0, dict(name=OP, done=False))
    if fault == "ambiguous":
        f.faults["lost_patch"] = True
    if fault == "unconfirmed":
        replace = f.provider.replace

        def ambiguous(*args):
            replace(*args)
            return None

        monkeypatch.setattr(f.provider, "replace", ambiguous)
    if fault == "ok":
        assert owner.execute(mail, f.provider) == kit.sha(docs["owner/completion.json"])
    else:
        with pytest.raises(ValueError, match="Keep records"):
            owner.execute(mail, f.provider)
    assert ("owner/completion.json" in docs) == (fault in {"ok", "missing-ack", "foreign-ack"})
    assert f.writes == ["manifest", "condition"][:expected]
