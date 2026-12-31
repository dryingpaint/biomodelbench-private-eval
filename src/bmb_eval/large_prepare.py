"""Bounded provider-side prep for native Parquet, string keys and provider-defined splits.

One source row supplies the same key to the public and private tables. Only declared
inputs and their files are linked to the model side; one disk-backed unique index
catches duplicate keys across record batches. Other layouts use the existing preparer.
"""

import contextlib
import json
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from .contract import check_frame
from .prepare import DataError, _inside, _link


def supported(c, data):
    if (
        not c.split
        or not c.split.by_column
        or c.data.include
        or c.data.private
        or not c.data.samples
        or not data.is_dir()
        or Path(c.data.samples).suffix != ".parquet"
    ):
        return False
    keys = {f.name for f in c.inputs if f.type == "string"}
    if not set(c.key) <= keys:
        return False
    path = _inside(data, c.data.samples)
    if path is None or not path.is_file():
        return False
    names = set(pq.ParquetFile(path).schema_arrow.names)
    return all(f.name in names for f in c.inputs + c.answers)


def prepare_split(c, data, dest, *, record_link=None):
    """dest is a new, private scratch directory whose owner cleans it on any failure."""
    src = _inside(data, c.data.samples)
    pf = pq.ParquetFile(src)
    inputs, answers = ([f.name for f in spec] for spec in (c.inputs, c.answers))
    files = [f.name for f in c.inputs if f.type == "file"]
    cols = list(dict.fromkeys(inputs + answers))
    sizes = {"validation": 0, "test": 0}
    # Build writers lazily from the first batch (including empty split tables);
    # keep the Arrow schema identical for dictionary and nullable columns.
    writers = {}
    with contextlib.ExitStack() as stack:
        db = stack.enter_context(contextlib.closing(sqlite3.connect(dest / "prepared-keys.sqlite")))
        db.execute("CREATE TABLE seen (key TEXT PRIMARY KEY) WITHOUT ROWID")

        def write(label, path, table):
            if label not in writers:
                path.parent.mkdir(parents=True, exist_ok=True)
                writers[label] = stack.enter_context(pq.ParquetWriter(path, table.schema))
            writers[label].write_table(table)

        for batch in pf.iter_batches(batch_size=4096, columns=cols):
            t = pa.Table.from_batches([batch])
            frame = t.to_pandas()
            for spec in (c.inputs, c.answers):
                invalid = check_frame(spec, frame, strict_columns=False, key=c.key)
                if invalid:
                    raise DataError([f"Invalid {invalid[0]} ({invalid[1]}) in the provider table."])
            try:
                db.executemany(
                    "INSERT INTO seen VALUES (?)",
                    (
                        (json.dumps(key, ensure_ascii=True, separators=(",", ":")),)
                        for key in frame[c.key].itertuples(index=False, name=None)
                    ),
                )
            except sqlite3.IntegrityError:
                raise DataError(["Duplicate sample key in the provider table."]) from None
            partition = frame[c.split.by_column].astype(str).str.strip().str.lower()
            if not partition.isin(sizes).all():
                raise DataError(["Every row must be assigned to validation or test."])
            write("answers", dest / "answers.parquet", t.select(answers))
            for name in sizes:
                mask = partition.eq(name).to_numpy()
                part = t.select(inputs).filter(pa.array(mask))
                side = dest / ("inputs_" + name)
                for col in files:
                    names = frame.loc[mask, col]
                    for rel in names.unique():
                        origin = _inside(data, rel)
                        if (
                            not origin
                            or not origin.is_file()
                            or origin.samefile(src)
                            or ".." in Path(rel).parts
                            or Path(rel).is_absolute()
                        ):
                            raise DataError(["Missing, protected or unsafe file reference."])
                        _link(origin, side / "files" / rel)
                        if record_link is not None:
                            record_link(side / "files" / rel)
                    part = part.set_column(
                        part.schema.get_field_index(col),
                        col,
                        pa.array("files/" + names, type=pa.string()),
                    )
                write(name, side / "samples.parquet", part)
                sizes[name] += len(part)
        db.commit()
    if not sum(sizes.values()):
        raise DataError(["The provider samples table is empty."])
    return (dest / "inputs_validation", dest / "inputs_test", sizes["validation"], sizes["test"])
