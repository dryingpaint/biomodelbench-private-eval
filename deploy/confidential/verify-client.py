"""Run the streamed provider CLI only from the matching installed release.

This guards against local package reuse and mixed Hub releases. It is not an
independent trust anchor, a worker attestation or an authorization to connect.
"""
from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path
import sys
import tarfile


def check(archive, expected, app, installed):
    if not installed.is_relative_to(Path(sys.prefix).resolve()) or sys.prefix == sys.base_prefix:
        return False
    with archive.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            return False
        stream.seek(0)
        with tarfile.open(fileobj=stream, mode="r:gz") as tar:
            names = [m.name for m in tar if m.name.startswith("src/bmb_eval/") and m.name.endswith(".py")]
            required = {"src/bmb_eval/" + name + ".py" for name in
                        ("__init__", "cli", "confidential", "enable_publication", "atlas_intake",
                         "prepare", "large_prepare", "sealed_shards")}
            actual = set()
            for path in installed.rglob("*"):
                if path.is_symlink():
                    return False
                if path.is_dir() or ("__pycache__" in path.relative_to(installed).parts and path.suffix == ".pyc"):
                    continue
                actual.add("src/bmb_eval/" + path.relative_to(installed).as_posix())
            if not required <= actual or len(names) != len(actual) or set(names) != actual:
                return False
            others = ["release.json", "deploy/confidential/verify-image.sh",
                      "deploy/confidential/verify-client.py"]
            for name in names + others:
                path = app / name if name in others else installed / name.removeprefix("src/bmb_eval/")
                entry = tar.getmember(name)
                if not entry.isfile() or path.is_symlink() or not path.is_file():
                    return False
                with tar.extractfile(entry) as original, path.open("rb") as copy:
                    if hashlib.file_digest(original, "sha256").digest() != hashlib.file_digest(copy, "sha256").digest():
                        return False
    return True


def main():
    try:
        origin = Path(importlib.util.find_spec("bmb_eval").origin)
        if origin.name != "__init__.py" or origin.is_symlink() or origin.parent.is_symlink():
            raise ValueError
        package = origin.resolve().parent
        ready = (sys.flags.isolated and sys.dont_write_bytecode and sys.argv[3:4] == ["connect-confidential"]
                 and check(Path(sys.argv[1]), sys.argv[2], Path(__file__).resolve().parents[2], package))
    except (AttributeError, OSError, ValueError, TypeError, KeyError, tarfile.TarError, EOFError):
        ready = False
    if not ready:
        sys.exit("Installed provider client does not match the release. Stop and contact the operator.")
    from bmb_eval import cli
    cli.main(sys.argv[3:])


if __name__ == "__main__":
    main()
