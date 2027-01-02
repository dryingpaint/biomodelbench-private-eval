"""Check the owner image recipe without Docker, installs, SDK calls or credentials."""
import ast
import json
from pathlib import Path
import re
import shlex
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
FOLDER = ROOT / "deploy/confidential/enable"
LOCK = "owner-requirements.lock"
MODULE = "deploy.confidential.enable"
FILES = {"approve", "cloud_observe", "invocation", "once", "owner_job",
         "provider_io", "release_mail", "request", "start", "verify_build"}


def recipe():
    text = (FOLDER / "OwnerJob.Dockerfile").read_text().replace("\\\n", "")
    return [line.split(maxsplit=1) for line in text.splitlines() if line and not line.startswith("#")]


def test_isolated_owner_only_recipe():
    steps = recipe()
    assert [name for name, _ in steps] == [
        "FROM", "COPY", "RUN", "COPY", "RUN", "USER", "RUN", "ENTRYPOINT"]
    base, lock, install, copy, dirs, user, smoke, entry = (body for _, body in steps)
    assert re.fullmatch(r"docker.io/library/python:3\.12-slim@sha256:[a-f0-9]{64}", base)
    assert f"FROM {base}" in (FOLDER.parent / "Dockerfile").read_text().splitlines()
    assert lock == f"deploy/confidential/enable/{LOCK} /tmp/{LOCK}"
    assert all(flag in shlex.split(install) for flag in (
        "--require-hashes", "--only-binary=:all:", "--isolated", f"/tmp/{LOCK}"))
    assert "--no-deps" not in install and install.endswith(" check")
    mode, *sources, target = shlex.split(copy)
    assert mode == "--chmod=0444" and len(sources) == len(FILES)
    assert set(sources) == {f"deploy/confidential/enable/{name}.py" for name in FILES}
    assert target == "/usr/local/lib/python3.12/site-packages/deploy/confidential/enable/"
    root = Path(target)
    assert shlex.split(dirs) == [
        "chmod", "0555", str(root.parent.parent), str(root.parent), str(root)]
    assert user == "65532:65532"
    *args, check = shlex.split(smoke)
    assert args == ["/usr/bin/openssl", "version", "&&", "python", "-I", "-B", "-c"]
    compile(check, "<build import check>", "exec")
    assert "owner_job.kit.build_verifier()" in check and "os.defpath" in check
    assert json.loads(entry) == ["python", "-I", "-B", "-m", MODULE + ".owner_job"]


def test_owner_imports_need_no_worker_or_interactive_tools(monkeypatch):
    # Also cover the adjacent non-imported verifier read by approve.py.
    local = {"owner_job", "verify_build"}
    for source in FILES:
        tree = ast.parse((FOLDER / f"{source}.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                if node.level or node.module == MODULE:
                    assert node.level <= 1
                    local.update([node.module] if node.level and node.module else
                                 [n.name for n in node.names])
                else:
                    assert node.module.split(".")[0] in sys.stdlib_module_names | {"google"}
            if isinstance(node, ast.Import):
                assert all(n.name.split(".")[0] in sys.stdlib_module_names for n in node.names)
    assert local == FILES
    monkeypatch.syspath_prepend(str(ROOT))
    from deploy.confidential.enable import owner_job, provider_io, release_mail

    assert callable(owner_job.kit.build_verifier())
    assert callable(owner_job.main) and callable(provider_io.Provider)
    assert callable(release_mail.ReleaseMail)


def test_owner_lock_matches_linux_amd64_python312_dependency_closure():
    # Use uv's dependency edges, not the much larger GPU/KMS worker package set.
    packages = tomllib.loads((ROOT / "uv.lock").read_text())["package"]
    worker = (FOLDER.parent / "requirements.lock").read_text().replace("\\\n", "")
    pins, dependencies = {}, set()
    for line in (FOLDER / LOCK).read_text().splitlines():
        if line.startswith("#"):
            continue
        match = re.fullmatch(r"([a-z0-9-]+)==([0-9.]+) --hash=(sha256:[a-f0-9]{64})", line)
        assert match, line
        name, version, digest = match.groups()
        assert name not in pins
        spec, = [pkg for pkg in packages if pkg["name"] == name and pkg["version"] == version]
        assert spec["source"] == {"registry": "https://pypi.org/simple"}
        wheel, = [w for w in spec["wheels"] if w["hash"] == digest]
        assert re.search(r"-(?:py3-none-any|cp312-cp312-manylinux[\w.]+_x86_64|"
                         r"cp3(?:10|11)-abi3-manylinux[\w.]+_x86_64)\.whl$", wheel["url"])
        locked, = [s for s in worker.splitlines() if s.startswith(f"{name}=={version} ")]
        assert f"--hash={digest}" in locked.split()
        pins[name] = spec
    remaining = ["google-auth", "google-cloud-storage"]
    while remaining:
        name = remaining.pop()
        if name not in dependencies:
            dependencies.add(name)
            remaining.extend(d["name"] for d in pins[name].get("dependencies", []))
    assert dependencies == pins.keys() and "requests" in pins
    # This lock pins a different cryptography for Intel macOS than for Linux.
    assert pins["cryptography"]["version"] == "50.0.2"
