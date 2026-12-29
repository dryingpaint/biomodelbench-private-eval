"""Offline tests only: never use a storage client, credentials or model bytes."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from bmb_eval import finish_copy as fc

SRC = "blobs/0123456789abcdef/"
DST = "blobs/finish/" + "ab12" * 16 + "/"
SHA, SIZE = "a" * 64, 5 << 30
CRC = "AQIDBA=="


def _metadata(prefix, generation):
    return SimpleNamespace(name=prefix + SHA, generation=generation, size=SIZE, crc32c=CRC)


@pytest.fixture
def bucket():
    b = Mock(spec=["get_blob", "blob"])
    b.source, b.existing = _metadata(SRC, 7), None
    b.get_blob.side_effect = lambda name, **kw: b.source if name == SRC + SHA else b.existing
    b.target = _metadata(DST, 11)
    b.target.rewrite = Mock(return_value=(None, SIZE, SIZE))
    b.blob.return_value = b.target
    return b


def run(bucket):
    return fc.copy_files(bucket, SRC, DST, {SHA: SIZE})


def test_sdk_pins_both_generations_on_every_step():
    # Use real SDK Blob + Bucket and replace the entire client with an offline stub.
    storage = pytest.importorskip("google.cloud.storage")
    from google.api_core.exceptions import NotFound
    client = Mock(spec=["_get_resource", "_post_resource"])
    meta = {"size": str(SIZE), "crc32c": CRC}
    client._get_resource.side_effect = [dict(meta, generation="7"), NotFound("absent")]
    client._post_resource.side_effect = [
        dict(done=False, objectSize=str(SIZE), totalBytesRewritten="123", rewriteToken="next"),
        dict(done=True, objectSize=str(SIZE), totalBytesRewritten=str(SIZE),
             resource=dict(meta, generation="11")),
    ]
    bucket = storage.Bucket(client, "offline")
    assert run(bucket) == 1
    reads, writes = client._get_resource.call_args_list, client._post_resource.call_args_list
    src, dst = bucket.blob(SRC + SHA).path, bucket.blob(DST + SHA).path
    assert [r.args[0] for r in reads] == [src, dst]
    assert [w.args[0] for w in writes] == [src + "/rewriteTo" + dst] * 2
    pins = dict(sourceGeneration=7, ifSourceGenerationMatch=7, ifGenerationMatch=0)
    assert [w.kwargs["query_params"] for w in writes] == [pins, dict(pins, rewriteToken="next")]
    for call in reads + writes:
        assert 0 < call.kwargs["timeout"] <= 15 and call.kwargs["retry"] is None


@pytest.mark.parametrize("source, target", [
    (SRC, SRC), (SRC, "blobs/2222222222222222/"), (SRC, "task/run/extra:score"),
    ("task/run:score", DST), (DST, "blobs/finish/" + "c" * 64 + "/"),
    ("blobs/0123456789ABCDEF/", DST), (SRC + "../", DST), ("blobs/" + "a" * 64 + "/", DST),
    ("blobs/0123456789abcde/", DST), (SRC, "else/"),
    (SRC, "blobs/finish/" + "a" * 63 + "/"), (SRC, "blobs/finish/" + "a" * 65 + "/"),
    (SRC, "blobs/finish/" + "A" * 64 + "/"), (SRC, DST.rstrip("/")),
    (SRC, DST + "../"), (SRC, DST + "\n"), (None, DST), (SRC, None),
])
def test_copy_only_from_agent_to_isolated_finish_prefix(bucket, source, target):
    with pytest.raises(fc.CopyError, match="invalid copy request"):
        fc.copy_files(bucket, source, target, {SHA: SIZE})
    assert not bucket.mock_calls


@pytest.mark.parametrize("files", [
    {SHA: SIZE, SHA + "\n": SIZE}, {SHA: True}, {SHA: -1},
    {f"{i:064x}": SIZE for i in range(129)},
])
def test_reject_batch_before_storage(bucket, files):
    with pytest.raises(fc.CopyError):
        fc.copy_files(bucket, SRC, DST, files)
    assert not bucket.mock_calls


@pytest.mark.parametrize("field, value", [
    ("name", DST + SHA), ("size", SIZE - 1), ("generation", None), ("generation", 0),
    ("generation", -1), ("generation", True), ("crc32c", None), ("crc32c", "invalid!"),
    ("crc32c", "AQIDBAU="), ("crc32c", "AQIDBB=="),  # wrong length, noncanonical padding
])
def test_unusable_source_cannot_start_rewrite(bucket, field, value):
    setattr(bucket.source, field, value)
    with pytest.raises(fc.CopyError):
        run(bucket)
    bucket.blob.assert_not_called()


def test_replay_and_missing_source_do_not_write_or_count(bucket):
    bucket.existing = _metadata(DST, 11)
    assert run(bucket) == 0
    bucket.source = None
    with pytest.raises(fc.CopyError):
        run(bucket)
    bucket.existing = None
    assert run(bucket) == 0
    bucket.blob.assert_not_called()


def test_lost_receipt_no_automatic_retry_and_safe_later_replay(bucket):
    def lost_receipt(*args, **kwargs):
        bucket.existing = bucket.target
        raise TimeoutError("lost receipt " + DST + SHA)

    bucket.target.rewrite.side_effect = lost_receipt
    with pytest.raises(fc.CopyError, match="storage copy failed"):
        run(bucket)
    assert run(bucket) == 0
    assert bucket.target.rewrite.call_count == 1


@pytest.mark.parametrize("field,value", [
    ("name", SRC + SHA), ("size", SIZE - 1), ("generation", 0), ("crc32c", "AAAAAA=="),
])
def test_mismatch_rejected_both_on_replay_and_on_write_receipt(bucket, field, value):
    setattr(bucket.target, field, value)
    with pytest.raises(fc.CopyError):
        run(bucket)
    bucket.existing = bucket.target
    with pytest.raises(fc.CopyError):
        run(bucket)
    assert bucket.target.rewrite.call_count == 1


@pytest.mark.parametrize("mutate", ["source", "destination"])
def test_mutation_mid_rewrite_aborts_without_retry_or_later_files(bucket, mutate):
    def rewrite(source, *, token, if_generation_match, if_source_generation_match, **kw):
        if token is None:
            return "next", 1, SIZE
        if mutate == "source":
            bucket.source = _metadata(SRC, 8)
        else:
            bucket.existing = _metadata(DST, 9)
        if (if_source_generation_match != bucket.source.generation
                or (if_generation_match == 0 and bucket.existing is not None)):
            raise RuntimeError("precondition " + SRC + SHA)
        return None, SIZE, SIZE

    bucket.target.rewrite.side_effect = rewrite
    with pytest.raises(fc.CopyError) as err:
        fc.copy_files(bucket, SRC, DST, {"b" * 64: 100, SHA: SIZE})
    assert SRC not in str(err.value) and SHA not in str(err.value)
    assert bucket.target.rewrite.call_count == 2
    assert [c.args[0] for c in bucket.get_blob.call_args_list] == [SRC + SHA, DST + SHA]


@pytest.mark.parametrize("receipt", [
    (None, SIZE - 1, SIZE), (None, SIZE, SIZE + 1), ("", 0, SIZE), ("next", SIZE + 1, SIZE),
])
def test_bad_progress_aborts_immediately(bucket, receipt):
    bucket.target.rewrite.return_value = receipt
    with pytest.raises(fc.CopyError):
        run(bucket)
    assert bucket.target.rewrite.call_count == 1


def test_no_endless_rewrite(bucket):
    bucket.target.rewrite.return_value = ("more", 0, SIZE)
    with pytest.raises(fc.CopyError):
        run(bucket)
    assert bucket.target.rewrite.call_count == 32


def test_deadline_is_shared_and_limits_each_rpc(bucket, monkeypatch):
    monkeypatch.setattr(fc, "monotonic", iter([0, 0, 87, 89, 90]).__next__)
    bucket.target.rewrite.return_value = ("more", 1, SIZE)
    with pytest.raises(fc.CopyError, match="deadline"):
        run(bucket)
    assert [c.kwargs["timeout"] for c in bucket.get_blob.call_args_list] == [15, 3]
    assert [c.kwargs["timeout"] for c in bucket.target.rewrite.call_args_list] == [1]


def test_bounded_queue_wait_without_io(bucket, monkeypatch):
    slots = Mock()
    slots.acquire.return_value = False
    monkeypatch.setattr(fc, "_SLOTS", slots)
    with pytest.raises(fc.CopyError, match="capacity"):
        run(bucket)
    slots.acquire.assert_called_once_with(timeout=90)
    slots.release.assert_not_called()
    assert not bucket.mock_calls


def test_seven_requests_share_four_slots_and_release_on_error(bucket):
    started, release = Barrier(5, timeout=5), Event()

    def block(*args, **kwargs):
        if release.is_set():
            return None, SIZE, SIZE
        started.wait()
        release.wait(5)
        raise TimeoutError("ambiguous write")

    bucket.target.rewrite.side_effect = block
    with ThreadPoolExecutor(7) as pool:
        pending = [pool.submit(run, bucket) for _ in range(7)]
        try:
            started.wait()
            assert bucket.get_blob.call_count == 8
        finally:
            release.set()
    assert sum(isinstance(p.exception(), fc.CopyError) for p in pending) == 4
    assert [p.result() for p in pending if not p.exception()] == [1, 1, 1]
