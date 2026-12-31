"""Installer checks with local release software and fictional directory layouts only."""
from __future__ import annotations

import hashlib
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tarfile

import pytest

from bmb_eval import hub, release

REPO = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("fault", ["none", "missing", "old", "extra", "stale-wheel", "link",
                                   "verifier", "release", "mismatch", "old-prefix"])
def test_exact_stream_install(tmp_path, monkeypatch, fault):
    archive = tmp_path / "package.tar.gz"
    archive.write_bytes(hub.code_tarball(REPO, release.info(REPO)))
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    app = tmp_path / "deployment with spaces" / "app"
    with tarfile.open(archive, "r:gz") as tar:
        tar.extractall(app, filter="data")
    check = runpy.run_path(str(app / "deploy/confidential/verify-client.py"))["check"]
    prefix = tmp_path / "environment"
    installed = prefix / "lib/bmb_eval"
    shutil.copytree(app / "src/bmb_eval", installed)
    module = installed / "enable_publication.py"
    if fault == "missing":
        module.unlink()
    if fault == "old":
        module.write_text("# previous publication client")
    if fault == "extra":
        (installed / "stale.py").write_text("# removed")
    if fault == "stale-wheel":
        (installed / "cli.so").write_bytes(b"old")
    if fault == "link":
        module.unlink()
        module.symlink_to(app / "src/bmb_eval/enable_publication.py")
    if fault == "verifier":
        (app / "deploy/confidential/verify-image.sh").write_text("# old")
    if fault == "release":
        (app / "release.json").write_text("{}")
    if fault == "mismatch":
        digest = "0" * 64
    monkeypatch.setattr(sys, "prefix", str(prefix if fault != "old-prefix" else tmp_path / "elsewhere"))
    assert check(archive, digest, app, installed) is (fault == "none")


@pytest.mark.parametrize("args", [
    ["--atlas-map", "map"], ["--atlas-m=map"], ["--require-stream"],
    ["--atlas-mapping", "map", "--hub", "example.invalid"],
    ["--atlas-mapping=map", "--dir=another"], ["--atlas-mapping=map", "--yes"],
    ["--atlas-mapping=one", "--atlas-mapping=two"],
])
def test_ambiguous_options_stop_before_setup(tmp_path, args):
    command = ["/bin/sh", str(REPO / "confidential.sh"), "ABCD-EFGH-IJKL", *args]
    result = subprocess.run(command, cwd=tmp_path, env={"PATH":str(tmp_path),
                            "MODAL_PROFILE":"biomodelbench","BMB_DIR":str(tmp_path / "provider")},
                            timeout=5, capture_output=True)
    assert result.returncode == 1 and not (tmp_path / "provider").exists()
    assert b"gcloud" not in result.stdout and b"ABCD-EFGH-IJKL" not in result.stdout + result.stderr
    assert b"full" in result.stdout or b"Atlas" in result.stdout
