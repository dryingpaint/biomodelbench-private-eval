#!/usr/bin/env bash
# Re-pin the sealed node image's Python packages (sandbox/lock.sh's twin). Resolves
# deploy/confidential/requirements.in under the sandbox image's own lock as constraints: a model
# finds the same packages at the same versions on a sealed node as on any other, which is what
# the task prompts promise (tests/test_confidential.py checks the two locks agree).
# Run after sandbox/lock.sh or after editing requirements.in; then commit both files and build,
# sign and publish a release (deploy/confidential/README.md).
set -euo pipefail
cd "$(dirname "$0")/../.."
uv pip compile deploy/confidential/requirements.in --python-version 3.12 \
  --python-platform x86_64-manylinux_2_28 --index-strategy unsafe-best-match \
  --constraint sandbox/requirements.lock --generate-hashes \
  -o deploy/confidential/requirements.lock
