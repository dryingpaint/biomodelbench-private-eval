"""Runs INSIDE the score sandbox. No submitted code runs here, and no
submitted bytes are parsed except canonical predictions (stdin, numpy arrays
loaded with allow_pickle=False, produced by the validate sandbox).

Joins predictions to the answers (and the samples table's scalar input
columns, for grouping), runs the task scorer, and writes the metrics JSON to
stdout for the controller's output gate. No network.

    BMB_TASK      dir with contract.yaml + score.py
    BMB_INPUTS    samples table (only key columns are read)
    BMB_ANSWERS      answers.parquet
    BMB_ANSWERS_DIR  (optional) scorer-only files; passed as score(df, answers_dir)
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import os
import sys
from pathlib import Path

EXIT_SCORER = 20


def _supported(field, dtype):
    """Only plain strings and lists of floating-point measurements.
    Private field names come from the scorer's contract, not the worker image.
    """
    import pyarrow as pa

    if field.type == "string":
        return dtype in (pa.string(), pa.large_string())
    return (field.type == "list" and pa.types.is_struct(dtype)
            and len(field.items) == dtype.num_fields
            and all(item.name == child.name and item.type == "float"
                    and pa.types.is_list(child.type) and pa.types.is_floating(child.type.value_type)
                    for item, child in zip(field.items, dtype)))


def _enable_join(contract, preds, path):
    """Align one input split without materializing both splits' nested rows in pandas."""
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    if (contract.key != ["cell_key"] or not contract.split or not contract.split.by_column
            or len(contract.outputs) != 1 or contract.outputs[0].type != "vector"
            or contract.outputs[0].length != 59 or preds.empty
            or "cell_key" in preds.index.names
            or preds.cell_key.dtype != pd.Series(["key"]).dtype
            or pd.api.types.infer_dtype(preds.cell_key) != "string"):
        return None
    with pq.ParquetFile(path) as source:
        schema = source.schema_arrow
        if (schema.pandas_metadata or {}).get("index_columns"):
            return None
        if (schema.names != [f.name for f in contract.answers] or len(schema) < 2
                or schema.names[0] != "cell_key" or contract.answers[0].type != "string"
                or not all(_supported(f, s.type) for f, s in zip(contract.answers, schema))):
            return None
        columns = schema.names[1:]

        # Check the full key space, including unused answers, before pruning row groups.
        keys = source.read(columns=["cell_key"])["cell_key"]
        requested = pa.array(preds.cell_key, type=keys.type)
        if keys.null_count or requested.null_count:
            return None
        if any(pc.count_distinct(col).as_py() != len(col) for col in (requested, keys)):
            raise pd.errors.MergeError("Merge keys are not unique; not a one-to-one merge")
        # Map each answer to its input position, or -1 for the other split.
        positions = pc.index_in(keys, value_set=requested).fill_null(-1).to_numpy()
        del keys, requested
        keep = positions >= 0
        if keep.sum() != len(preds):
            raise RuntimeError("answers do not cover every input key")

        parts = []
        start = 0
        for group in range(source.num_row_groups):
            end = start + source.metadata.row_group(group).num_rows
            mask = keep[start:end]
            if mask.any():
                part = source.read_row_group(group, columns=columns)
                parts.append(part if mask.all() else part.filter(mask))
            start = end
    answers = pa.concat_tables(parts).to_pandas()
    del parts
    answers.index = positions[keep]
    if not preds.index.equals(pd.RangeIndex(len(preds))):
        preds = preds.reset_index(drop=True)
    if not answers.index.equals(preds.index):
        answers = answers.reindex(preds.index)
    return pd.concat([preds, answers], axis=1)


def _join_answers(contract, preds, path):
    import pandas as pd

    if contract.id == "he_cell_protein_v1" and contract.version == 7:
        joined = _enable_join(contract, preds, path)
        if joined is not None:
            return joined
    answers = pd.read_parquet(path, columns=[f.name for f in contract.answers])
    return preds.merge(answers, on=contract.key, how="inner", validate="one_to_one")


def main() -> None:
    import pandas as pd

    from bmb_eval.contract import Contract, from_canonical

    task = Path(os.environ["BMB_TASK"])
    contract = Contract.load(task / "contract.yaml")
    # Keys plus scalar inputs (e.g. endpoint, assay) so scorers can group by them.
    scalar_inputs = [f.name for f in contract.inputs if f.type in ("string", "int", "float", "bool")]
    inputs = pd.read_parquet(os.environ["BMB_INPUTS"], columns=scalar_inputs)
    preds = from_canonical(contract, sys.stdin.buffer.read(), len(inputs))
    preds = pd.concat([inputs.reset_index(drop=True), preds], axis=1)

    df = _join_answers(contract, preds, os.environ["BMB_ANSWERS"])
    if len(df) != len(inputs):
        raise RuntimeError("answers do not cover every input key")

    spec = importlib.util.spec_from_file_location("task_score", task / "score.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    answers_dir = Path(os.environ["BMB_ANSWERS_DIR"]) if os.environ.get("BMB_ANSWERS_DIR") else None
    takes_dir = len(inspect.signature(module.score).parameters) > 1
    metrics = module.score(df, answers_dir) if takes_dir else module.score(df)
    sys.stdout.write(json.dumps(
        metrics, default=lambda o: o.item() if hasattr(o, "item") else str(o)))


if __name__ == "__main__":
    from bmb_eval.sandbox_entry import run
    run(main, {BaseException: (EXIT_SCORER, True)})
