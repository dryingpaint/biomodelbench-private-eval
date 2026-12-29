#!/usr/bin/env bash
# Pin every package of the Modal sandbox image, with hashes (see requirements.txt). The
# standard sandbox's lock is a constraint, so a model gets the same versions on both.
set -euo pipefail
cd "$(dirname "$0")"
uv pip compile requirements.txt -c ../requirements.lock --python-version 3.12 \
  --python-platform x86_64-manylinux_2_28 --generate-hashes --no-header -o requirements.lock
