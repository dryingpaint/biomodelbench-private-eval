"""Stage ONLY the public, hash-pinned v6 package, under a separate synthetic ID."""
import argparse
from pathlib import Path

from bmb_eval.cli import write_task_files
from bmb_eval.enable_canary import ORIGINAL, TASK, verified_fixture
from bmb_eval.hub import HubStore


def stage(source, dest):
    files = HubStore.package_files(source)
    key = "contract.yaml"
    prefix = f"id: {ORIGINAL}\n"
    if not isinstance(files.get(key), str) or not files[key].startswith(prefix):
        raise ValueError("Not the public Enable v6 fixture")
    files[key] = f"id: {TASK}\n" + files[key][len(prefix):]
    verified_fixture(files)
    dest.mkdir(exist_ok=False)
    write_task_files(files, dest)
    verified_fixture(HubStore.package_files(dest))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("public_release", type=Path)
    ap.add_argument("new_directory", type=Path)
    args = ap.parse_args()
    stage(args.public_release, args.new_directory)
