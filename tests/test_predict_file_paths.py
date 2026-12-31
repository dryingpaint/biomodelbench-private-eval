"""Differential checks against the original per-row pathlib mapping."""
import io
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from bmb_eval.sandbox_entry import predict

ROOT = Path("/data/inputs")


def scalar(paths, root):
    return paths.map(lambda p: str(root / p) if isinstance(p, str) else p)


def buffers(paths):
    if getattr(paths.dtype, "storage", None) == "pyarrow":
        return [(c.offset, [bytes(b) if b else None for b in c.buffers()])
                for c in paths.array.__arrow_array__().chunks]


@pytest.mark.parametrize("odd", [
    "/abs", "./x", "a//b", "a/../b", "a/./b", "trailing/", "", "é", "x\n", "x\0y", None,
])
def test_unusual_entry_keeps_entire_column_on_pathlib(odd, monkeypatch):
    paths = pd.Series(["rgb/file.npy"] * 1024 + [odd], name="he_rgb")
    expected = scalar(paths, ROOT)
    calls = []
    original = paths.map
    monkeypatch.setattr(paths, "map", lambda fn: calls.append(fn) or original(fn))
    actual = predict._file_paths(paths, ROOT)
    assert len(calls) == 1
    pd.testing.assert_series_equal(actual, expected, check_exact=True)
    assert buffers(actual) == buffers(expected)


@pytest.mark.parametrize("root", [ROOT, Path("/"), Path("relative")])
@pytest.mark.parametrize("dtype", ["str", "object", "string[python]", "string[pyarrow]"])
def test_path_dtype_and_root(root, dtype):
    paths = pd.Series(["Xx/y.o.npy", "f-2"] * 512, dtype=dtype, name="file")
    expected = scalar(paths, root)
    actual = predict._file_paths(paths, root)
    pd.testing.assert_series_equal(actual, expected, check_exact=True)
    assert buffers(actual) == buffers(expected)


def test_bulk_join_on_default_arrow_strings(monkeypatch):
    paths = pd.Series(["rgb/f_1.npy"] * 1024)
    if not ROOT.is_absolute() or getattr(paths.dtype, "storage", None) != "pyarrow":
        pytest.skip("pandas does not infer Arrow strings")
    expected = scalar(paths, ROOT)
    monkeypatch.setattr(paths, "map", lambda fn: pytest.fail("unexpected scalar map"))
    pd.testing.assert_series_equal(predict._file_paths(paths, ROOT), expected)


def test_respect_nondefault_string_storage():
    paths = pd.Series(["rgb/f_1.npy"] * 1024)
    with pd.option_context("mode.string_storage", "python"):
        pd.testing.assert_series_equal(predict._file_paths(paths, ROOT), scalar(paths, ROOT))


def test_missing_root_keeps_join_error():
    paths = pd.Series(["a.npy"] * 1024)
    with pytest.raises(TypeError) as original:
        scalar(paths, None)
    with pytest.raises(TypeError) as actual:
        predict._file_paths(paths, None)
    assert str(actual.value) == str(original.value)


@pytest.mark.parametrize("n", [0, 1, 255, 256, 1023, 1024, 1025, 3173])
def test_model_sees_identical_batches_and_output_bytes(n, monkeypatch):
    contract = {"id": "he_cell_protein_v1", "version": 7,
                "key": ["cell"], "outputs": [{"name": "expression"}],
                "inputs": [{"name": "cell", "type": "int"}, {"name": "rgb", "type": "file"}],
                "prediction": {"batch_size": 1024}}
    source = pd.DataFrame({"cell": np.arange(n), "rgb": [f"rgb/f_{i % 3}.npy" for i in range(n)]})
    raw = source.to_parquet(index=False, row_group_size=111)

    def run():
        seen = []

        def model(batch, folder):
            assert folder == ROOT
            seen.append((batch.copy(), buffers(batch.rgb)))
            batch["cell"] += len(seen)
            return np.repeat(batch.cell.to_numpy()[:, None], 59, axis=1)

        module = SimpleNamespace(predict=model)
        result = predict._predict_task(module, contract, io.BytesIO(raw), ROOT)
        return seen, predict._parquet(result)

    actual, output = run()
    monkeypatch.setattr(predict, "_file_paths", scalar)
    expected, reference = run()
    assert output == reference
    assert len(actual) == len(expected) == (n + 1023) // 1024
    for (batch, storage), (ref, ref_storage) in zip(actual, expected):
        pd.testing.assert_frame_equal(batch, ref, check_exact=True)
        assert storage == ref_storage


@pytest.mark.parametrize("name, version", [
    ("other", 7), ("he_cell_protein_v1", 6), ("he_cell_protein_v1", 8),
    ("he_cell_protein_v1", "7"), ("he_cell_protein_v1", 7.0), (None, None),
])
def test_other_contracts_do_not_use_bulk_join(name, version, monkeypatch):
    monkeypatch.setattr(predict, "_file_paths", lambda *args: pytest.fail("different contract"))
    contract = {"id": name, "version": version, "key": ["cell"],
                "inputs": [{"name": "cell", "type": "int"}, {"name": "rgb", "type": "file"}],
                "outputs": [{"name": "y"}]}
    rows = pd.DataFrame({"cell": range(1024), "rgb": ["rgb/image.npy"] * 1024})

    def predict_rows(batch, folder):
        pd.testing.assert_series_equal(batch.rgb, scalar(rows.rgb, ROOT))
        return batch.cell.to_numpy()

    result = predict._predict_task(SimpleNamespace(predict=predict_rows), contract,
                                   io.BytesIO(rows.to_parquet(index=False)), ROOT)
    assert len(result) == 1024
