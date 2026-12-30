"""The bulk decoder must agree with the former pandas route, including errors."""
import io

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bmb_eval import contract as c
from bmb_eval.errors import EvalError
from bmb_eval.sandbox_entry.validate import _aligned_vectors


def example(dtype):
    contract = c.Contract.from_dict({
        "id": "he_cell_protein_v1", "version": 7, "key": ["cell_key"],
        "inputs": [{"name": "cell_key", "type": "string"}],
        "outputs": [{"name": "expression", "type": "vector", "length": 59,
                     "min": 0, "max": 255}],
        "metrics": [{"name": "cell_rank_r"}], "headline": "cell_rank_r",
    }, public=True)
    keys = pd.DataFrame({"cell_key": ["z", "b", "a", "zz"]})
    values = np.random.default_rng(7).uniform(0, 255, (4, 59)).astype(dtype)
    values[0, :3] = [-0., 0., 255.]
    return contract, keys, keys.assign(expression=list(values))


def table_of(frame, group_size=2):
    return pq.read_table(io.BytesIO(frame.to_parquet(index=False, row_group_size=group_size)))


def legacy(contract, table, keys):
    return c.to_canonical(contract, c.validate_predictions(contract, table.to_pandas(), keys))


@pytest.mark.parametrize("dtype", ["float32", "float64"])
@pytest.mark.parametrize("group_size", [1, 2, 3, 4])
def test_exact_bytes(dtype, group_size):
    contract, keys, data = example(dtype)
    table = table_of(data, group_size)
    assert _aligned_vectors(contract, table, keys) == legacy(contract, table, keys)


@pytest.mark.parametrize("value", [-1., 255.1, np.inf, -np.inf, np.nan])
def test_bad_value(value):
    contract, keys, data = example("float64")
    data.expression.iloc[1][0] = value
    table = table_of(data)
    with pytest.raises(EvalError) as ref:
        legacy(contract, table, keys)
    with pytest.raises(EvalError) as fast:
        result = _aligned_vectors(contract, table, keys)
        if result is None:
            c.validated_canonical(contract, table.to_pandas(), keys)
    assert fast.value.detail == ref.value.detail


@pytest.mark.parametrize("change", [
    "short", "ragged", "null", "duplicate", "order", "extra", "ints",
    "task", "version", "metadata", "null_key", "sliced", "empty", "type",
])
def test_guard(change):
    contract, keys, data = example("float64")
    if change == "short":
        data.at[3, "expression"] = np.ones(58)
    if change == "ragged":
        data.at[0, "expression"] = np.ones(58)
        data.at[1, "expression"] = np.ones(60)
    if change == "null":
        data.at[2, "expression"] = None
    if change == "duplicate":
        keys.iloc[0, 0] = data.iloc[0, 0] = "a"
    if change == "order":
        data = data[::-1]
    if change == "extra":
        data["x"] = 1
    if change == "ints":
        data.expression = [a.astype(int) for a in data.expression]
    if change == "task":
        contract.id += "2"
    if change == "version":
        contract.version += 1
    if change == "null_key":
        data.at[0, "cell_key"] = None
    if change == "type":
        contract.outputs[0].name = "other"
    table = table_of(data)
    if change == "metadata":
        table = table.replace_schema_metadata(None)
    if change == "sliced":
        table = table.slice(1)
    if change == "empty":
        table = table.slice(0, 0)
        keys = keys.iloc[:0]
    assert _aligned_vectors(contract, table, keys) is None


def test_nonzero_chunk_offset():
    contract, keys, data = example("float64")
    table = table_of(data).slice(1, 2)
    keys = keys.iloc[1:3].reset_index(drop=True)
    assert _aligned_vectors(contract, table, keys) == legacy(contract, table, keys)


@pytest.mark.parametrize("which", ["keys", "predictions"])
def test_ambiguous_index_not_accepted(which):
    contract, keys, data = example("float64")
    if which == "keys":
        keys.index.name = "cell_key"
        table = table_of(data)
    else:
        data.index.name = "cell_key"
        table = pq.read_table(io.BytesIO(data.to_parquet(index=None)))
    assert _aligned_vectors(contract, table, keys) is None
    with pytest.raises(ValueError, match="ambiguous"):
        legacy(contract, table, keys)
    with pytest.raises(ValueError, match="ambiguous"):
        c.validated_canonical(contract, table.to_pandas(), keys)
