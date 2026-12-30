"""Runs INSIDE the validate sandbox. No submitted code, no answers, no network.

Parses the untrusted predictions parquet (stdin), checks it against the
public output contract and the input keys, and writes canonical predictions
(see contract.to_canonical) to stdout. A compromised parser here gains
nothing: the sandbox holds no answers, and its only outputs are an
enumerated rejection or arrays the bundle could have produced anyway.

    BMB_INPUTS         samples table (only key and candidate columns are read)
    BMB_CONTRACT_FILE  public contract JSON

Exit 0: stdout is canonical predictions.
Exit 3: stdout is {"column": ..., "reason": ...} JSON.
"""
from __future__ import annotations

import io
import json
import os
import sys

EXIT_INVALID = 3


def _aligned_vectors(contract, table, inputs):
    """Decode only stock, dense, row-aligned v7 float vectors in bulk.

    Any other representation (including custom pandas metadata) goes
    through the original decoder. No values are rounded or inferred.
    """
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc

    from bmb_eval.contract import _archive, _check_numbers, candidate_columns, check_frame, invalid

    if (contract.id != "he_cell_protein_v1" or contract.version != 7
            or contract.key != ["cell_key"] or candidate_columns(contract)
            or not isinstance(inputs.index, pd.RangeIndex) or inputs.index.name is not None
            or len(contract.outputs) != 1 or not len(inputs) or len(inputs) != len(table)
            or table.column_names != ["cell_key", "expression"]):
        return None
    field = contract.outputs[0]
    values = table["expression"]
    if ((field.name, field.type, field.length) != ("expression", "vector", 59)
            or not pa.types.is_list(values.type)
            or values.type.value_type not in (pa.float32(), pa.float64())
            or values.null_count or table["cell_key"].null_count):
        return None
    probe = pd.DataFrame({"cell_key": ["k"], "expression": [
        np.zeros(field.length, dtype=values.type.value_type.to_pandas_dtype())]})
    normal = pa.Schema.from_pandas(probe, preserve_index=False)
    if not table.schema.equals(normal) or table.schema.metadata != normal.metadata:
        return None
    if not pc.all(pc.equal(pc.list_value_length(values), field.length)).as_py():
        return None
    flat = pc.list_flatten(values)
    if flat.null_count:
        return None
    keys = table.select(["cell_key"]).to_pandas()
    spec = [f for f in contract.inputs if f.name in contract.key]
    if (not keys.equals(inputs) or
            check_frame(spec, keys, strict_columns=True, key=contract.key)):
        return None
    matrix = flat.to_numpy(zero_copy_only=False).astype(float, copy=False).reshape(len(keys), field.length)
    if reason := _check_numbers(field, matrix):
        raise invalid(field.name, reason)
    return _archive({field.name: matrix})


def main() -> None:
    import pandas as pd
    import pyarrow.parquet as pq

    from pathlib import Path

    from bmb_eval.contract import Contract, candidate_columns, invalid, validated_canonical
    from bmb_eval.errors import EvalError

    contract = Contract.from_dict(json.loads(Path(os.environ["BMB_CONTRACT_FILE"]).read_text()),
                                  public=True)
    input_keys = pd.read_parquet(os.environ["BMB_INPUTS"],
                                 columns=contract.key + candidate_columns(contract))
    data = sys.stdin.buffer.read()
    key = ",".join(contract.key)
    try:
        try:
            pf = pq.ParquetFile(io.BytesIO(data))
            # Check declared shape from metadata before decoding any pages.
            if pf.metadata.num_rows > len(input_keys):
                raise invalid(key, "unexpected_keys")
            if pf.metadata.num_rows < len(input_keys):
                raise invalid(key, "missing_keys")
            if len(pf.schema_arrow) > len(contract.key) + len(contract.outputs):
                raise invalid("*", "unexpected_column")
            table = pf.read()
            canonical = _aligned_vectors(contract, table, input_keys)
            if canonical is None:
                preds = table.to_pandas()
        except EvalError:
            raise
        except Exception:
            raise invalid("*", "unreadable")
        if canonical is None:
            canonical = validated_canonical(contract, preds, input_keys)
    except EvalError as e:
        sys.stdout.write(json.dumps(e.detail))
        sys.exit(EXIT_INVALID)
    sys.stdout.buffer.write(canonical)


if __name__ == "__main__":
    from bmb_eval.sandbox_entry import run
    run(main)
