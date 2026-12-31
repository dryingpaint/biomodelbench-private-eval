"""Synthetic parity with the unoptimized validator and single-sample file expansion."""
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from bmb_eval import contract as c
from bmb_eval.errors import EvalError
from bmb_eval.sandbox_entry.predict import _predict_task


def fixture():
    contract = c.Contract.from_dict({
        "id": "he_cell_protein_v1", "version": 7, "key": ["cell_key"],
        "inputs": [{"name": "cell_key", "type": "string"}],
        "outputs": [{"name": "expression", "type": "vector", "length": 59,
                     "min": 0, "max": 255}],
        "metrics": [{"name": "cell_rank_r"}], "headline": "cell_rank_r",
    }, public=True)
    keys = pd.DataFrame({"cell_key": ["z", "b", "a"]})
    data = keys.assign(expression=list(np.arange(177, dtype=float).reshape(3, 59)))
    return contract, data, keys


@pytest.mark.parametrize("dtype", [np.float32, np.float64, np.int32, np.uint8])
def test_exact_archive_without_join(dtype, monkeypatch):
    contract, data, keys = fixture()
    data["expression"] = [v.astype(dtype) for v in data.expression]
    expected = c.to_canonical(contract, c.validate_predictions(contract, data, keys))
    monkeypatch.setattr(c, "validate_predictions", lambda *a: pytest.fail("unexpected fallback"))
    assert c.validated_canonical(contract, data, keys) == expected


@pytest.mark.parametrize("change", ["duplicate", "both_duplicate", "null_key", "other_key",
                                    "too_short", "too_long", "null", "object", "extra",
                                    "missing", "no_expression", "negative", "above", "nan", "infinite"])
def test_rejections_unchanged(change):
    contract, data, keys = fixture()
    if change in ("duplicate", "both_duplicate"):
        data.at[1, "cell_key"] = "a"
        if change == "both_duplicate":
            keys.at[1, "cell_key"] = "a"
    elif change in ("null_key", "other_key"):
        data.at[0, "cell_key"] = None if change == "null_key" else "wrong"
    elif change in ("too_short", "too_long", "null", "object"):
        data.at[1, "expression"] = {"too_short": np.zeros(58), "too_long": np.zeros(60),
                                    "null": None, "object": "not a vector"}[change]
    elif change == "extra":
        data["extra"] = 4
    elif change == "missing":
        data = data.iloc[1:]
    elif change == "no_expression":
        data = data.drop(columns="expression")
    else:
        data.expression.iloc[1][0] = {"negative": -1, "above": 256, "nan": np.nan,
                                       "infinite": np.inf}[change]
    with pytest.raises(EvalError) as legacy:
        c.validate_predictions(contract, data, keys)
    with pytest.raises(EvalError) as fast:
        c.validated_canonical(contract, data, keys)
    assert fast.value.detail == legacy.value.detail


@pytest.mark.parametrize("change", ["order", "task", "version", "list", "empty"])
def test_fallback_preserves_input_order(change, monkeypatch):
    contract, data, keys = fixture()
    if change == "order":
        data = data.iloc[::-1]
    elif change == "task":
        contract.id = "different"
    elif change == "version":
        contract.version += 1
    elif change == "list":
        data["expression"] = data.expression.map(list)
    else:
        data, keys = data.iloc[:0], keys.iloc[:0]
    legacy = c.validate_predictions
    expected = c.to_canonical(contract, legacy(contract, data, keys))
    calls = []
    monkeypatch.setattr(c, "validate_predictions", lambda *a: calls.append(True) or legacy(*a))
    assert c.validated_canonical(contract, data, keys) == expected and calls == [True]


def test_field_paths_preserve_batches_and_object_identity(tmp_path):
    contract, _, _ = fixture()
    contract.batch_size = 2
    contract.inputs.append(c.Field(name="he_rgb", type="file"))
    data = pd.DataFrame({"cell_key": list("abcde"), "he_rgb": ["x", "x", "x", "y", "x"]})
    path = tmp_path / "samples.parquet"
    data.to_parquet(path, index=False)
    batches = []

    def predict(df):
        batches.append(df.he_rgb.tolist())
        return np.zeros((len(df), 59))

    with pd.option_context("mode.string_storage", "python"):
        for folder in (tmp_path / "first", tmp_path / "second"):
            out = _predict_task(SimpleNamespace(predict=predict), contract.public(), path, folder)
            assert out.cell_key.tolist() == list("abcde")
            x, y = str(folder / "x"), str(folder / "y")
            assert batches[-3:] == [[x, x], [x, y], [x]]
            assert batches[-3][0] is not batches[-3][1]
