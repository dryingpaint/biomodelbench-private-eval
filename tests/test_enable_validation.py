"""Synthetic checks for Enable v7's bulk validator; no provider files or tasks."""
import hashlib
import io
import json
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from bmb_eval import contract, enable_once
from bmb_eval.sandbox_entry import validate


@pytest.fixture
def public(monkeypatch):
    assert validate._ENABLE_V7 == enable_once.CONTRACT
    # Use a minimal generated stand-in rather than shipping the enrollment.
    spec = {
        "id": "he_cell_protein_v1", "version": 7, "key": ["cell_key"],
        "inputs": [{"name": "cell_key", "type": "string"}],
        "outputs": [{"name": "expression", "type": "vector", "length": 59, "max": 255}],
        "metrics": [{"name": "metric"}], "headline": "metric",
    }
    fingerprint = hashlib.sha256(json.dumps(spec, sort_keys=True, separators=(",", ":")).encode())
    monkeypatch.setattr(validate, "_ENABLE_V7", fingerprint.hexdigest())
    return spec


def frames(dtype="float64"):
    keys = pd.DataFrame({"cell_key": ["z", "b", "a", "é", "e\u0301"]})
    array = np.random.default_rng(7).uniform(0, 255, (len(keys), 59)).astype(dtype)
    array[0, :3] = [-0., 0., 255.]
    return keys, keys.assign(expression=list(array))


def table_of(frame, group_size=2):
    raw = frame.to_parquet(index=False, row_group_size=group_size)
    return pq.ParquetFile(io.BytesIO(raw)).read()


@pytest.mark.parametrize("dtype", ["float32", "float64", "int16", "int64", "uint8", "uint64"])
@pytest.mark.parametrize("group_size", [1, 2, 5])
def test_archive_bytes(public, dtype, group_size, tmp_path, monkeypatch):
    keys, frame = frames(dtype)
    data = table_of(frame, group_size)
    c = contract.Contract.from_dict(public, public=True)
    for start in (0, 1):  # also exercise sliced Arrow list offsets
        table = data.slice(start)
        inputs = keys.iloc[start:].reset_index(drop=True)
        ordered = contract.validate_predictions(c, table.to_pandas(), inputs)
        matrix = validate._enable_vectors(public, table, inputs)
        np.testing.assert_array_equal(matrix, np.stack(ordered.expression).astype(float), strict=True)
    expected = contract.to_canonical(c, contract.validate_predictions(c, data.to_pandas(), keys))
    monkeypatch.setattr(contract, "validate_predictions", lambda *_: pytest.fail("fell back"))
    raw = frame.to_parquet(index=False, row_group_size=group_size)
    assert run_stage(monkeypatch, tmp_path, public, keys, raw, reference=False) == (0, expected)


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf, 255.01, -0.1])
def test_invalid_values_never_fast_tracked(public, value):
    keys, frame = frames()
    table = table_of(frame)
    frame.at[0, "expression"][0] = value
    # Arrow can carry non-finite numbers without marking them null.
    values = pa.array(list(frame.expression), from_pandas=False, type=table.field(1).type)
    assert not values.values.null_count
    table = table.set_column(1, table.field(1), values)
    assert validate._enable_vectors(public, table, keys) is None


@pytest.mark.parametrize("change", ["id", "version", "limit", "labels", "metadata",
                                    "field_metadata", "ambiguous", "swap", "empty"])
def test_only_exact_contract_and_layout(public, change):
    keys, frame = frames()
    table = table_of(frame)
    if change == "id":
        public["id"] += "_other"
    elif change == "version":
        public["version"] = 8
    elif change == "limit":
        public["outputs"][0]["max"] = 250
    elif change == "labels":
        public["outputs"][0]["labels"] = [str(i) for i in range(59)]
    elif change == "metadata":
        table = table.replace_schema_metadata(None)
    elif change == "field_metadata":
        field = table.field(1).with_metadata({b"arbitrary": b"data"})
        table = table.set_column(1, field, table.column(1))
    elif change == "ambiguous":
        keys.index.name = "cell_key"
    elif change == "swap":
        table = table.select(["expression", "cell_key"])
    else:
        keys, table = keys.iloc[:0], table.slice(0, 0)
    assert validate._enable_vectors(public, table, keys) is None


def run_stage(monkeypatch, tmp_path, spec, keys, data, *, reference):
    """Drive the real validator twice with identical bytes and compare the whole reply."""
    src, path = tmp_path / "inputs.parquet", tmp_path / "contract.json"
    keys.to_parquet(src, index=False)
    path.write_text(json.dumps(spec))
    out = io.TextIOWrapper(io.BytesIO(), encoding="utf8")
    with monkeypatch.context() as m:
        m.setenv("BMB_INPUTS", str(src))
        m.setenv("BMB_CONTRACT_FILE", str(path))
        m.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(data)))
        m.setattr(sys, "stdout", out)
        if reference:
            m.setattr(validate, "_enable_vectors", lambda *_: None)
        code = 0
        try:
            validate.main()
        except SystemExit as exc:
            code = exc.code
        out.flush()
        return code, out.buffer.getvalue()


@pytest.mark.parametrize("case", [
    "valid", "reverse", "short", "ragged", "null_vector", "null_element", "duplicate",
    "both_duplicate", "combined", "missing_key", "null_key", "negative", "above", "nan",
    "infinity", "negative_infinity", "more", "less", "extra", "malformed",
])
def test_stock_decision_and_output_bytes(monkeypatch, tmp_path, public, case):
    keys, frame = frames()
    if case == "reverse":
        frame = frame.iloc[::-1]
    if case in ("short", "ragged"):
        frame.at[0, "expression"] = np.zeros(58)
        if case == "ragged":
            frame.at[1, "expression"] = np.zeros(60)  # total size looks right
    if case == "null_vector":
        frame.at[0, "expression"] = None
    if case == "null_element":
        frame.at[0, "expression"] = [0.] * 58 + [None]
    if case in ("duplicate", "both_duplicate", "combined"):
        frame.at[0, "cell_key"] = "a"
        if case == "both_duplicate":
            keys.at[0, "cell_key"] = "a"
    if case in ("missing_key", "null_key"):
        frame.at[0, "cell_key"] = "unknown" if case == "missing_key" else None
    if case in ("negative", "above", "nan", "infinity", "negative_infinity", "combined"):
        frame.at[1, "expression"][0] = {
            "negative": -1, "above": 256, "nan": np.nan, "infinity": np.inf,
            "negative_infinity": -np.inf, "combined": 256,
        }[case]
    if case == "more":
        frame = pd.concat([frame, frame.iloc[:1]])
    if case == "less":
        frame = frame.iloc[1:]
    if case == "extra":
        frame["other"] = 0
    raw = b"broken" if case == "malformed" else frame.to_parquet(index=False, row_group_size=2)
    expected = run_stage(monkeypatch, tmp_path, public, keys, raw, reference=True)
    assert expected[0] == (0 if case in ("valid", "reverse", "negative") else validate.EXIT_INVALID)
    assert run_stage(monkeypatch, tmp_path, public, keys, raw, reference=False) == expected
