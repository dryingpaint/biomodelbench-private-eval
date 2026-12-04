"""Functional/integrity tests of the new format, bounded preparation and rollout."""

import io
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from bmb_eval import confidential as c, large_prepare as lp
from bmb_eval import sealed_stream as framing
from bmb_eval.contract import Contract
from bmb_eval.prepare import DataError
from bmb_eval.sealed_launcher import approved_image


def test_multiple_records_roundtrip_and_final(monkeypatch):
    monkeypatch.setattr(framing, "BLOCK", 23)
    key = os.urandom(32)
    dst = io.BytesIO()
    enc = framing.Writer(dst, "task", key, b"wrapped")
    data = os.urandom(8193)
    for start in range(0, len(data), 57):
        enc.write(data[start : start + 57])
    enc.finish()
    envelope = dst.getvalue()

    def read(blob, task="task"):
        src = io.BytesIO(blob)
        assert src.read(len(framing.MAGIC)) == framing.MAGIC
        with io.BufferedReader(
            framing.Reader(src, task, lambda w: key if w == b"wrapped" else b"")
        ) as r:
            return r.read()

    assert read(envelope) == data
    from nacl.exceptions import CryptoError

    for blob in (
        envelope[:-1],
        envelope + b"x",
        envelope[:80],
        envelope[:-37] + bytes([envelope[-37] ^ 1]) + envelope[-36:],
    ):
        with pytest.raises((ValueError, CryptoError)):
            read(blob)
    with pytest.raises(CryptoError):
        read(envelope, "different-task")


def test_single_cloud_object_and_legacy_worker_read(tmp_path, monkeypatch):
    from google.cloud import storage
    import sys
    from google import cloud

    task = tmp_path / "task"
    data = tmp_path / "data"
    task.mkdir()
    (task / "score.py").write_text("# approved")
    (task / "stale.txt").write_text("not approved")
    data.mkdir()
    (data / "answers.parquet").write_bytes(b"private example")
    node = {"task": "new", "node_id": "n"}
    written = {}
    keys = {}

    def gcloud(*args, **kw):
        if args[:2] == ("kms", "encrypt"):
            keys[b"wrapped"] = kw["input"]
            assert "--plaintext-file=-" in args
            Path(args[args.index("--ciphertext-file") + 1]).write_bytes(b"wrapped")
        else:
            assert args[:2] == ("storage", "cp")
            written[args[3].removeprefix("gs://provider/")] = Path(args[2]).read_bytes()

    monkeypatch.setattr(c, "_gcloud", gcloud)
    c.upload_stream("project", "k", "gs://provider", task, data, node, ["score.py"])
    assert set(written) == {"bmb/new.tar.enc"}
    assert written["bmb/new.tar.enc"].startswith(framing.MAGIC)
    keys[b"wrapped2"] = os.urandom(32)
    written["bmb/old.tar.enc"] = c.encrypt(
        keys[b"wrapped2"], c.pack(task, data, {"task": "old"}), "old"
    )
    written["bmb/old.dek.enc"] = b"wrapped2"

    class Obj:
        generation = 7

        def __init__(self, n):
            self.name = n

        def open(self, mode, **kwargs):
            assert mode == "rb" and kwargs["if_generation_match"] == 7
            return io.BytesIO(written[self.name])

        def download_as_bytes(self):
            return written[self.name]

    bucket = SimpleNamespace(list_blobs=lambda prefix: [Obj(n) for n in written], blob=Obj)
    monkeypatch.setattr(c, "_attested_credentials", lambda env: None)
    monkeypatch.setattr(storage, "Client", lambda **kw: SimpleNamespace(bucket=lambda n: bucket))
    kms = SimpleNamespace(
        decrypt=lambda name, ciphertext: SimpleNamespace(plaintext=keys[ciphertext])
    )
    kmspkg = SimpleNamespace(KeyManagementServiceClient=lambda **kw: kms)
    monkeypatch.setitem(sys.modules, "google.cloud.kms", kmspkg)
    monkeypatch.setattr(cloud, "kms", kmspkg, raising=False)
    dest = tmp_path / "restore"
    dest.mkdir()
    tasks, *_ = c.unseal({"BUCKET": "gs://provider", "KEY": "k"}, dest)
    assert set(tasks) == {"old", "new"}
    assert sorted(p.name for p in tasks["new"][0].iterdir()) == ["score.py"]
    assert (tasks["new"][1] / "answers.parquet").read_bytes() == b"private example"
    # An interrupted replacement is never promoted into the task/data directories.
    written["bmb/new.tar.enc"] = written["bmb/new.tar.enc"][:-1]
    dest = tmp_path / "incomplete"
    dest.mkdir()
    with pytest.raises(ValueError):
        c.unseal({"BUCKET": "gs://provider", "KEY": "k"}, dest)
    assert not (dest / "tasks/new").exists()


def test_streamed_parquet_fixed_split(tmp_path):
    raw = {
        "id": "demo",
        "version": 1,
        "key": ["id"],
        "data": {"samples": "cells.parquet"},
        "inputs": [{"name": "id", "type": "string"}, {"name": "image", "type": "file"}],
        "answers": [
            {"name": "id", "type": "string"},
            {"name": "partition", "type": "string"},
            {"name": "truth", "type": "float"},
        ],
        "outputs": [{"name": "value", "type": "float"}],
        "metrics": [{"name": "r", "type": "float"}],
        "headline": "r",
        "split": {"by_column": "partition"},
    }
    contract = Contract.from_dict(raw)
    data = tmp_path / "source"
    data.mkdir()
    (data / "a.bin").write_bytes(b"x")
    (data / "b.bin").write_bytes(b"y")
    n = 5001

    def rows():
        split = ["validation" if i % 2 else "test" for i in range(n)]
        return pd.DataFrame(
            {
                "id": [str(i) for i in range(n)],
                "image": ["a.bin" if i % 2 else "b.bin" for i in range(n)],
                "truth": [1.0] * n,
                "partition": split,
                "hidden": ["omit"] * n,
            }
        )

    df = rows()
    file = data / "cells.parquet"
    df.to_parquet(file)
    assert lp.supported(contract, data)
    target = tmp_path / "stage"
    target.mkdir()
    val, test, nv, nt = lp.prepare_split(contract, data, target)
    assert (nv, nt) == (2500, 2501)
    for side, name in ((val, "a.bin"), (test, "b.bin")):
        table = pd.read_parquet(side / "samples.parquet")
        assert list(table) == ["id", "image"]
        assert table.image.eq("files/" + name).all()
        assert [p.name for p in (side / "files").iterdir()] == [name]
    assert list(pd.read_parquet(target / "answers.parquet")) == ["id", "partition", "truth"]
    df.loc[n - 1, "id"] = "0"
    df.to_parquet(file)
    second = tmp_path / "dups"
    second.mkdir()
    with pytest.raises(DataError, match="Duplicate"):
        lp.prepare_split(contract, data, second)


def test_previous_image_remains_pinned():
    store = Mock()
    store.setting = {
        "confidential": {"digest": "new", "image": "b"},
        "approved_sealed_image:old": {"digest": "old", "image": "a"},
    }.get
    assert approved_image(store, {"digest": "old"})["image"] == "a"
    assert approved_image(store, {"digest": "new"})["image"] == "b"
    with pytest.raises(ValueError):
        approved_image(store, {"digest": "unknown"})
