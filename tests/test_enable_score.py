"""Synthetic score-sandbox parity tests; no provider files or task code."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bmb_eval.contract import Contract
from bmb_eval.sandbox_entry import score


@pytest.fixture
def contract():
    return Contract.from_dict({
        "id": "he_cell_protein_v1", "version": 7, "key": ["cell_key"],
        "inputs": [{"name": name, "type": typ} for name, typ in [
            ("cell_key", "string"), ("field_key", "string"), ("he_rgb", "file"),
            ("x_px", "float"), ("y_px", "float"), ("panel_id", "string"),
        ]],
        "outputs": [{"name": "expression", "type": "vector", "length": 59}],
        "answers": [
            {"name": "cell_key", "type": "string"}, {"name": "group_name", "type": "string"},
            {"name": "fold", "type": "string"},
            {"name": "observations", "type": "list", "max_items": 4,
             "items": [{"name": "amount", "type": "float"}]},
        ],
        "split": {"by_column": "fold"},
        "metrics": [{"name": "cell_rank_r"}], "headline": "cell_rank_r",
    })


def _answers(tmp_path, keys=("z", "b", "a", "c", "x", "y")):
    table = pa.table({
        "cell_key": keys,
        "group_name": ["g1", "g2", "g1", "g1", "g2", "g2"],
        "fold": ["test", "validation", "validation", "validation", "test", "test"],
        "observations": [{"amount": [i + 0.5] * (2 + i % 2)} for i in range(6)],
    })
    path = tmp_path / "answers.parquet"
    pq.write_table(table, path, row_group_size=2)
    return path


@pytest.mark.parametrize("keys", [
    ["b", "a", "c"], ["c", "b", "a"], ["x", "z", "y"], ["x", "a"], ["a"],
])
def test_enable_exact_join(contract, tmp_path, keys, monkeypatch):
    path = _answers(tmp_path)
    preds = pd.DataFrame({"cell_key": keys, "field_key": ["f"] * len(keys),
                          "expression": list(np.arange(59 * len(keys)).reshape(-1, 59))})
    if keys == ["c", "b", "a"]:
        preds.index = [10, 9, 8]
    expected = preds.merge(pd.read_parquet(path), on="cell_key", validate="one_to_one")
    # A mixed set stays mixed for the task scorer to reject; never infer a split.
    read = pq.ParquetFile.read_row_group
    groups = []

    def track(source, i, **kwargs):
        groups.append(i)
        return read(source, i, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "read_row_group", track)
    actual = score._join_answers(contract, preds, path)
    assert groups == sorted({"zbacxy".index(k) // 2 for k in keys})
    pd.testing.assert_frame_equal(actual.drop(columns="observations"),
                                  expected.drop(columns="observations"))
    for row, ref in zip(actual.observations, expected.observations, strict=True):
        assert row.keys() == ref.keys()
        np.testing.assert_array_equal(row["amount"], ref["amount"], strict=True)


@pytest.mark.parametrize("inputs,answers", [
    ("aba", "zbacxy"),   # repeated on input side
    ("abc", "zbaaxy"),   # repeated among selected answers
    ("abc", "zbacxz"),   # repeated only on the other split, in different groups
    ("abc", "zbacxa"),   # duplicate across folds
])
def test_global_uniqueness(contract, tmp_path, inputs, answers):
    preds = pd.DataFrame({"cell_key": list(inputs)})
    with pytest.raises(pd.errors.MergeError):
        score._join_answers(contract, preds, _answers(tmp_path, list(answers)))


def test_incomplete_answers(contract, tmp_path):
    with pytest.raises(RuntimeError, match="answers do not cover every input key"):
        score._join_answers(contract, pd.DataFrame({"cell_key": ["a", "missing"]}),
                            _answers(tmp_path))


@pytest.mark.parametrize("which", ["predictions", "answers"])
def test_ambiguous_answer_join(contract, tmp_path, which):
    preds = pd.DataFrame({"cell_key": ["a"]})
    path = _answers(tmp_path)
    if which == "answers":
        answers = pd.read_parquet(path)
        answers.index.name = "cell_key"
        answers.to_parquet(path, index=None)
    else:
        preds.index.name = "cell_key"
    with pytest.raises(ValueError, match="ambiguous"):
        preds.merge(pd.read_parquet(path), on="cell_key", how="inner", validate="one_to_one")
    with pytest.raises(ValueError, match="ambiguous"):
        score._join_answers(contract, preds, path)


def test_key_dtype_and_pandas_metadata(contract, tmp_path):
    path = _answers(tmp_path)
    frame = pd.read_parquet(path)
    frame.to_parquet(path, index=False, row_group_size=2)
    for dtype in (object, "string", str):
        preds = pd.DataFrame({"cell_key": pd.Series(["c", "a"], dtype=dtype)})
        expected = preds.merge(frame, on="cell_key", validate="one_to_one")
        actual = score._join_answers(contract, preds, path)
        pd.testing.assert_frame_equal(actual.drop(columns="observations"),
                                      expected.drop(columns="observations"))


@pytest.mark.parametrize("drift", [
    "task", "version", "key", "split", "output", "item", "physical", "nulls",
])
def test_fallback(contract, tmp_path, drift, monkeypatch):
    path = _answers(tmp_path)
    if drift == "task":
        contract.id += "_other"
    elif drift == "version":
        contract.version = 8
    elif drift == "key":
        contract.key = ["cell_key", "group_name"]
    elif drift == "split":
        contract.split = None
    elif drift == "output":
        contract.outputs[0].length = 58
    elif drift == "item":
        contract.answers[-1].items[0].type = "int"
    elif drift == "nulls":
        path = _answers(tmp_path, ["z", "b", "a", "c", None, "y"])
    else:
        answers = pd.read_parquet(path)
        answers["observations"] = 3
        answers.to_parquet(path, index=False)
    reads = []
    read = pd.read_parquet

    def track(*args, **kwargs):
        reads.append(args[0])
        return read(*args, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", track)
    preds = pd.DataFrame({"cell_key": ["a"]})
    if drift == "key":
        preds["group_name"] = "g1"
    actual = score._join_answers(contract, preds, path)
    assert reads == [path]
    assert actual.cell_key.tolist() == ["a"]
