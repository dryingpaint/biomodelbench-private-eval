"""Offline opt-in cohort-sized I/O test, no cloud or patient data. E.g. --gib 24."""

import argparse
import hashlib
import os
from pathlib import Path
import shutil
import tempfile
import time

from bmb_eval.confidential import pack_stream, unpack_stream
from bmb_eval.sealed_stream import MAGIC


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--gib", type=int, required=True)
    args = p.parse_args()
    if not 1 <= args.gib <= 128:
        p.error("use 1..128 GiB on a synthetic test machine")
    with tempfile.TemporaryDirectory(prefix="bmb-synthetic-large-") as tmp:
        root = Path(tmp)
        if shutil.disk_usage(root).free < (2 * args.gib + 8) * 2**30:
            p.error("insufficient scratch disk (requires 2 x test size + 8 GiB)")
        task = root / "task"
        task.mkdir()
        (task / "fixture.txt").write_text("synthetic test only")
        fields = root / "data" / "inputs_test" / "fields"
        fields.mkdir(parents=True)
        seed = root / "image"
        seed.write_bytes(os.urandom(16 << 20))
        digest = hashlib.sha256(seed.read_bytes()).digest()
        count = args.gib * 64
        for i in range(count):
            os.link(seed, fields / str(i))
        node = {"task": "synthetic-large", "node_id": "test"}
        key = os.urandom(32)
        start = time.monotonic()
        print(
            f"Sealing {count} synthetic fields ({args.gib} GiB), lossless gzip + secretstream",
            flush=True,
        )
        path = root / "upload.enc"
        with path.open("xb") as f:
            pack_stream(f, task, root / "data", node, key, b"test-wrapped-key", ["fixture.txt"])
        size = path.stat().st_size
        assert size >= args.gib * 2**30 * 0.99
        print(
            f"Sealed {size:,} bytes in {time.monotonic() - start:.1f}s; verifying every field",
            flush=True,
        )

        def unwrap(blob):
            assert blob == b"test-wrapped-key"
            return key

        with path.open("rb") as f:
            assert f.read(len(MAGIC)) == MAGIC
            assert (
                unpack_stream(
                    f, node["task"], unwrap, root / "unsealed/task", root / "unsealed/data"
                )
                == node
            )
        output = root / "unsealed/data/inputs_test/fields"
        assert len(list(output.iterdir())) == count
        for i in range(count):
            with (output / str(i)).open("rb") as f:
                assert hashlib.file_digest(f, "sha256").digest() == digest
        print(
            f"PASS: {size:,} ciphertext bytes; {count} fields byte-verified; {time.monotonic() - start:.1f}s",
            flush=True,
        )


if __name__ == "__main__":
    main()
