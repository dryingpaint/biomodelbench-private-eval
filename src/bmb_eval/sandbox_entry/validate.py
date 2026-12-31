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

import hashlib
import io
import json
import os
import sys

EXIT_INVALID = 3

# The same public contract fingerprint as enable_once.CONTRACT. Do not import
# controller modules into the prediction-validation sandbox.
_ENABLE_V7 = "3f18a38ada852a4ae66e2066d1a23442a699709acb1f796603b42d5576555447"


def _enable_vectors(public, table, inputs):
    """Read the stock, aligned v7 matrix in bulk instead of building Python rows.

    Everything outside this narrow case, including non-standard pandas metadata,
    uses the regular validation path. Never change order or infer missing values.
    """
    if (public.get("id") != "he_cell_protein_v1" or public.get("version") != 7
            or not len(inputs) or len(inputs) != len(table)
            or table.column_names != ["cell_key", "expression"]):
        return None
    encoded = json.dumps(public, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(encoded).hexdigest() != _ENABLE_V7:
        return None

    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc

    vectors = table["expression"]
    if (not isinstance(inputs.index, pd.RangeIndex) or inputs.index.name is not None
            or not pa.types.is_list(vectors.type) or vectors.null_count
            or table["cell_key"].null_count):
        return None
    dtype = vectors.type.value_type
    if dtype not in (pa.float32(), pa.float64()) and not pa.types.is_integer(dtype):
        return None

    # Derive the trusted metadata from our installed writer, never the bundle.
    probe = pd.DataFrame({"cell_key": ["k"], "expression": [
        np.zeros(59, dtype=dtype.to_pandas_dtype())]})
    expected = pa.Schema.from_pandas(probe, preserve_index=False)
    if (not table.schema.equals(expected) or table.schema.metadata != expected.metadata
            or any(field.metadata for field in table.schema)
            or vectors.type.value_field.metadata):
        return None
    table.validate(full=True)
    keys = table.select(["cell_key"]).to_pandas()
    if not keys.equals(inputs) or keys.duplicated().any():
        return None
    if not pc.all(pc.equal(pc.list_value_length(vectors), 59)).as_py():
        return None
    values = pc.list_flatten(vectors)
    if values.null_count:
        return None
    matrix = values.to_numpy(zero_copy_only=False).astype(float, copy=False).reshape(len(keys), 59)
    # Only take the fast path for valid values. Let the standard checks decide
    # the exact error (and precedence) for everything else.
    if not (0 <= matrix.min() and matrix.max() <= 255):  # also excludes NaN and infinities
        return None
    return matrix


def main() -> None:
    import pandas as pd
    import pyarrow.parquet as pq

    from pathlib import Path

    from bmb_eval.contract import (Contract, candidate_columns, invalid, to_canonical,
                                   validate_predictions)
    from bmb_eval.errors import EvalError

    public = json.loads(Path(os.environ["BMB_CONTRACT_FILE"]).read_text())
    contract = Contract.from_dict(public, public=True)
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
            matrix = _enable_vectors(public, table, input_keys)
            if matrix is None:
                preds = table.to_pandas()
            del table
        except EvalError:
            raise
        except Exception:
            raise invalid("*", "unreadable")
        if matrix is None:
            ordered = validate_predictions(contract, preds, input_keys)
    except EvalError as e:
        sys.stdout.write(json.dumps(e.detail))
        sys.exit(EXIT_INVALID)
    if matrix is None:
        sys.stdout.buffer.write(to_canonical(contract, ordered))
    else:
        import numpy as np

        # Same archive format and write boundary as contract.to_canonical.
        out = io.BytesIO()
        np.savez(out, expression=matrix)
        sys.stdout.buffer.write(out.getvalue())


if __name__ == "__main__":
    from bmb_eval.sandbox_entry import run
    run(main)
