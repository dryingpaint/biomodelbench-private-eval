"""Only synthetic local JSON, in-memory storage, and the SDK's exception types."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
from threading import Lock
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import release_mail as m


APPROVAL, PULSE = "owner/approval.json", "bmb/lease.json"
FIRST, SECOND = b'{"n":1}', b'{"n":2}'


def test_real_sdk_shapes_with_fake_transport(monkeypatch):
    storage = pytest.importorskip("google.cloud.storage")
    from google.api_core.exceptions import NotFound

    # Real Blob & Bucket, no real client, auth or HTTP. Exercise the SDK's
    # generation conversion, typed absence and live URL preconditions.
    client = Mock(spec=["get_bucket", "_get_resource", "_http", "_connection"])
    client._bucket_metadata_cache = None
    client._http = object()
    client._connection = SimpleNamespace(API_BASE_URL="https://offline.invalid", user_agent="fake")
    bucket = storage.Bucket(client, m.BUCKET)
    bucket._set_properties(dict(
        projectNumber="599875669868", versioning={"enabled": True},
        iamConfiguration={"uniformBucketLevelAccess": {"enabled": True},
                          "publicAccessPrevention": "enforced"}))
    client.get_bucket.return_value = bucket
    meta = dict(size=str(len(FIRST)), generation="9007199254740999", metageneration="1",
                contentType="application/json",
                md5Hash=base64.b64encode(hashlib.md5(FIRST, usedforsecurity=False).digest()).decode())
    client._get_resource.side_effect = [NotFound("missing"), meta]
    upload = Mock(return_value=meta)
    download = Mock(side_effect=lambda _, out, *a, **kw: out.write(FIRST))
    monkeypatch.setattr(storage.Blob, "_do_upload", upload)
    monkeypatch.setattr(storage.Blob, "_do_download", download)
    owner = m.ReleaseMail(client, "owner")
    assert owner.read(APPROVAL, optional=True) is None
    assert owner.create(APPROVAL, FIRST) is True
    assert upload.call_args.args[5] == 0
    args = download.call_args.args
    params = parse_qs(urlsplit(args[2]).query)
    assert args[0] is client._http and args[6] is True
    assert params["ifGenerationMatch"] == [meta["generation"]] and "generation" not in params
    assert params["ifMetagenerationMatch"] == ["1"]
    for call in [upload.call_args, download.call_args, *client._get_resource.call_args_list]:
        assert call.kwargs["retry"] is None


def test_storage_reads_stay_on_request_thread(monkeypatch):
    """Cloud Storage 3.17.1 can otherwise fetch or evict metadata asynchronously."""
    import socket
    import threading

    monkeypatch.setattr(socket, "has_ipv6", False)
    storage = pytest.importorskip("google.cloud.storage")
    from google.api_core.exceptions import NotFound
    from google.auth.credentials import AnonymousCredentials
    from deploy.confidential.enable import owner_job, provider_io

    attempts = []
    monkeypatch.setattr(threading.Thread, "start", lambda self: attempts.append(True))
    monkeypatch.setattr(socket, "socket", lambda *a, **k: pytest.fail("unexpected socket"))
    identity = AnonymousCredentials()
    with owner_job._session(identity) as session:
        ordinary = storage.Client(project=m.approve.PROJECT, credentials=identity, _http=session)
        original = ordinary._bucket_metadata_cache
        monkeypatch.setattr(ordinary, "get_bucket", lambda *a, **k: pytest.fail("unbounded client"))
        for unknown in (ordinary, SimpleNamespace()):
            with pytest.raises(ValueError):
                m.ReleaseMail(unknown, "owner")
            with pytest.raises(ValueError):
                provider_io.Provider(session, unknown, {})
        with pytest.raises(ValueError):
            m.dedicated_client(project=m.approve.PROJECT, identity=AnonymousCredentials(), session=session)
        client = m.dedicated_client(project=m.approve.PROJECT, identity=identity, session=session)
        assert client._http is session and ordinary._bucket_metadata_cache is original
        assert client._bucket_metadata_cache is None
        # A cold object read and a 404 after a successful bucket read must not
        # schedule extra GETs. Preserve the foreground checks in each case.
        observer = Mock(side_effect=[NotFound("absent"), dict(
            name=m.BUCKET, projectNumber=m.approve.NUMBER, versioning={"enabled": True},
            iamConfiguration={"uniformBucketLevelAccess": {"enabled": True},
                              "publicAccessPrevention": "enforced"}), NotFound("absent")])
        monkeypatch.setattr(client, "_get_resource", observer)
        assert client.bucket(m.approve.BUCKET).get_blob(m.approve.SEED, timeout=5, retry=None) is None
        bucket = client.get_bucket(m.BUCKET, timeout=2, retry=None)
        assert bucket.get_blob(APPROVAL, timeout=2, retry=None) is None
        # get_blob can translate NotFound before the SDK sees it for
        # eviction; exercise a missing download body through the span, too.
        blob = bucket.blob(APPROVAL)
        download = Mock(side_effect=NotFound("missing body"))
        monkeypatch.setattr(blob, "_do_download", download)
        with pytest.raises(NotFound):
            blob.download_as_bytes(raw_download=True, timeout=2, retry=None)
        download.assert_called_once()
        assert not attempts and observer.call_count == 3
        monkeypatch.setattr(storage, "__version__", "unreviewed")
        with pytest.raises(ValueError):
            m.dedicated_client(project=m.approve.PROJECT, identity=identity, session=session)


class Memory:
    """Emulate versioned live objects, without any real client or SDK request."""

    _bucket_metadata_cache = None

    def __init__(self):
        self.name, self.project_number, self.versioning_enabled = m.BUCKET, 599875669868, True
        self.iam_configuration = SimpleNamespace(
            public_access_prevention="enforced", uniform_bucket_level_access_enabled=True)
        self.items, self.writes, self.reads, self.lock = {}, [], [], Lock()
        self.generation = 9007199254740999
        self.after_upload = self.before_read = lambda *a: None

    def get_bucket(self, name, *, retry, timeout):
        assert name == self.name and retry is None and 0 < timeout <= 5
        return self

    def get_blob(self, name, *, retry, timeout):
        assert retry is None and 0 < timeout <= 5
        self.reads.append(name)
        return self.items.get(name)

    def put(self, name, data):
        self.generation += 1
        digest = base64.b64encode(hashlib.md5(data, usedforsecurity=False).digest()).decode()
        self.items[name] = SimpleNamespace(
            name=name, generation=self.generation, metageneration=1, data=data, size=len(data),
            content_type="application/json", content_encoding=None, md5_hash=digest)
        return self.items[name]

    def blob(self, name):
        obj = SimpleNamespace(generation=None)

        def upload(data, *, content_type, checksum, retry, timeout, if_generation_match):
            assert content_type == "application/json" and checksum == "md5"
            assert retry is None and 0 < timeout <= 5
            with self.lock:
                self.writes.append((name, if_generation_match))
                expected = self.items[name].generation if name in self.items else 0
                if expected != if_generation_match:
                    raise ValueError("wrong expected generation")
                obj.generation = self.put(name, data).generation
            self.after_upload(obj)

        def download(*, if_generation_match, if_metageneration_match,
                     raw_download, retry, timeout, start, end):
            assert obj.generation is None and retry is None and 0 < timeout <= 5
            assert if_metageneration_match == 1 and raw_download and start == 0
            assert end == m._LIMITS.get(name, 4096)
            self.before_read()
            item = self.items[name]
            if item.generation != if_generation_match:
                raise pytest.importorskip("google.api_core.exceptions").PreconditionFailed("moved")
            return item.data

        obj.upload_from_string, obj.download_as_bytes = upload, download
        return obj


@pytest.mark.parametrize("role", ["owner", "reviewer", "bmb"])
def test_exact_paths_and_roles(role):
    store = Memory()
    writer = m.ReleaseMail(store, role)
    owner = {f"owner/{x}.json" for x in ("approval", "bound", "created", "started", "completion")}
    bmb = {f"bmb/{x}.json" for x in ("ack", "lease", "review", "readiness", "retirement",
                                      "provenance", "enable-pool-v1")}
    reviewer = {f"reviewer/{x}.json" for x in ("ready", "policy", "withdrawn", "lease")}
    all_paths = owner | reviewer | bmb
    readable = all_paths if role != "bmb" else bmb | {
        APPROVAL, "owner/completion.json", "reviewer/withdrawn.json", "reviewer/lease.json"}
    for name in all_paths | {"bmb/../owner/bound.json", "reviewer/other.json", m.approve.SEED}:
        method = writer.pulse if name.endswith("/lease.json") else writer.create
        if name.startswith(role + "/") and name in all_paths:
            assert method(name, FIRST) is True
        else:
            with pytest.raises(ValueError):
                method(name, FIRST)
            store.put(name, FIRST)
        if name in readable:
            assert writer.read(name) == FIRST
        else:
            with pytest.raises(ValueError):
                writer.read(name, optional=True)
    assert set(store.reads) == readable
    assert {key for key, _ in store.writes} == {name for name in all_paths if name.startswith(role + "/")}


@pytest.mark.parametrize("field,value", [
    ("project_number", 9), ("project_number", "599875669868"), ("versioning_enabled", False),
    ("public_access_prevention", "inherited"), ("uniform_bucket_level_access_enabled", False),
])
def test_bucket_drift(field, value):
    store = Memory()
    owner = m.ReleaseMail(store, "owner")
    setattr(store if hasattr(store, field) else store.iam_configuration, field, value)
    with pytest.raises(ValueError):
        owner.create(APPROVAL, FIRST)
    with pytest.raises(ValueError):
        m.ReleaseMail(store, "bmb")
    assert not store.reads and not store.writes


@pytest.mark.parametrize("field,value", [
    ("name", PULSE), ("generation", True), ("generation", 0), ("generation", 2**63),
    ("metageneration", 2), ("metageneration", True), ("md5_hash", ""), ("size", 4097),
    ("size", True), ("size", len(FIRST) - 1), ("content_type", "text/plain"),
    ("content_encoding", "gzip"), ("data", SECOND),
])
def test_metadata_or_corrupt_read_never_counts_as_absence(field, value):
    store = Memory()
    reader = m.ReleaseMail(store, "bmb")
    setattr(store.put(APPROVAL, FIRST), field, value)
    with pytest.raises(ValueError):
        reader.read(APPROVAL, optional=True)


def test_optional_missing_only_on_confirmed_not_found():
    store = Memory()
    reader = m.ReleaseMail(store, "bmb")
    assert reader.read(APPROVAL, optional=True) is None
    with pytest.raises(ValueError):
        reader.read(APPROVAL)
    store.put(APPROVAL, FIRST)
    assert reader.read(APPROVAL, optional=True) == FIRST
    store.put(APPROVAL, FIRST)
    with pytest.raises(ValueError):
        reader.read(APPROVAL, optional=True)
    del store.items[APPROVAL]
    with pytest.raises(ValueError):
        reader.read(APPROVAL, optional=True)

    def denied(*args, **kwargs):
        raise PermissionError("untrusted diagnostic")

    store.get_blob = denied
    with pytest.raises(ValueError, match="not confirmed") as exc:
        m.ReleaseMail(store, "owner").read(APPROVAL, optional=True)
    assert "untrusted" not in str(exc.value)


@pytest.mark.parametrize("payload", [
    b"", FIRST.decode(), b"[]", b"123", b"{", b'{"x":0,"x":1}', b'{"x":NaN}',
    b'{"x":1e999}', b'{"x":Infinity}', b"\xff", b"{}" + b" " * 4095,
])
def test_only_bounded_json_object_bytes(payload):
    store = Memory()
    with pytest.raises(ValueError):
        m.ReleaseMail(store, "owner").create(APPROVAL, payload)
    assert not store.writes


def test_exact_packet_sizes_and_bytes():
    store = Memory()
    bmb = m.ReleaseMail(store, "bmb")
    for name, limit in m._LIMITS.items():
        raw = FIRST.ljust(limit)
        with pytest.raises(ValueError):
            bmb.create(name, raw + b" ")
        assert bmb.create(name, raw) is True
        assert bmb.read(name) == raw


def test_one_writer_wins_even_across_instances():
    store = Memory()

    def issue(i):
        writer = m.ReleaseMail(store, "owner")
        try:
            return writer.create(APPROVAL, FIRST)
        except ValueError:
            return False

    with ThreadPoolExecutor(max_workers=5) as pool:
        assert sum(pool.map(issue, range(10))) == 1
    assert store.writes == [(APPROVAL, 0)] * 10 and len(store.items) == 1


@pytest.mark.parametrize("read_first", [False, True])
def test_rotations_use_own_preceding_live_version_only(read_first):
    store = Memory()
    a, b = (m.ReleaseMail(store, "bmb") for _ in range(2))
    with pytest.raises(ValueError):
        a.create(PULSE, FIRST)
    with pytest.raises(ValueError):
        a.pulse("bmb/ack.json", FIRST)
    assert a.pulse(PULSE, FIRST) is True
    old = store.generation
    if read_first:
        assert b.read(PULSE) == FIRST
    with pytest.raises(ValueError):
        b.pulse(PULSE, SECOND)  # Reading someone else's lease never adopts it.
    assert a.pulse(PULSE, SECOND) is True
    latest = store.generation
    store.put(PULSE, FIRST)
    if read_first:
        assert a.read(PULSE) == FIRST
    with pytest.raises(ValueError):
        a.pulse(PULSE, SECOND)
    generations = (0, old) if read_first else (0, 0, old, latest)
    assert store.writes == [(PULSE, n) for n in generations]


@pytest.mark.parametrize("name", [APPROVAL, "reviewer/lease.json"])
def test_cannot_recreate_known_deleted_record(name):
    store = Memory()
    mbox = m.ReleaseMail(store, name.split("/")[0])
    store.put(name, FIRST)
    assert mbox.read(name) == FIRST
    del store.items[name]
    with pytest.raises(ValueError):
        (mbox.create if name == APPROVAL else mbox.pulse)(name, SECOND)
    assert not store.writes


@pytest.mark.parametrize("case", ["lost", "missing", "wrong", "rotated", "bad-body"])
@pytest.mark.parametrize("name,role", [(PULSE, "bmb"), (APPROVAL, "owner")])
def test_unknown_write_never_retried(name, role, case):
    store = Memory()
    mbox = m.ReleaseMail(store, role)

    def damage(blob):
        if case == "lost":
            raise TimeoutError("not a receipt")
        if case == "missing":
            del store.items[name]
        if case == "wrong":
            blob.generation = 9
        if case == "rotated":
            store.put(name, FIRST)
        if case == "bad-body":
            store.items[name].data = SECOND

    store.after_upload = damage
    method = mbox.pulse if name == PULSE else mbox.create
    for _ in range(2):
        with pytest.raises(ValueError):
            method(name, FIRST)
    assert store.writes == [(name, 0)]


@pytest.mark.parametrize("name,times,ok", [(PULSE, 1, True), (PULSE, 2, False), (APPROVAL, 1, False)])
def test_resample_only_once_on_confirmed_lease_race(name, times, ok):
    pytest.importorskip("google.api_core.exceptions")
    store = Memory()
    reader = m.ReleaseMail(store, "owner")
    store.put(name, FIRST)

    def rotate():
        if len(store.reads) <= times:
            store.put(name, SECOND)

    store.before_read = rotate
    if ok:
        assert reader.read(name) == SECOND
    else:
        with pytest.raises(ValueError):
            reader.read(name, optional=True)
    assert len(store.reads) == (2 if name == PULSE else 1)
