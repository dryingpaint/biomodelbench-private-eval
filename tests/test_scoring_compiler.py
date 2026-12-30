"""A missing compiler must fail the build, not the first submitted model."""
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from bmb_eval import compiler_smoke, modal_backend, sandbox


ROOT = Path(__file__).resolve().parents[1]
PROBE = Path("src/bmb_eval/compiler_smoke.py")


@pytest.mark.parametrize("recipe", ["sandbox/Dockerfile", "sandbox/modal/Dockerfile",
                                     "deploy/confidential/Dockerfile"])
def test_compiler_required_on_every_scoring_image(recipe):
    text = (ROOT / recipe).read_text()
    install = next(line for line in text.splitlines() if "apt-get install" in line)
    assert "g++" in install.split()
    run = "RUN python -I -B /opt/bmb/bmb_eval/compiler_smoke.py cpu"
    assert run in text.splitlines()
    assert text.index("pip install") < text.index("COPY src/bmb_eval") < text.index(run)


def test_compiler_probe_in_provider_and_modal_stamps(tmp_path):
    assert str(PROBE) in sandbox.SANDBOX_FILES
    assert not modal_backend._context_filter(ROOT)(PROBE)
    for f in (*sandbox.SANDBOX_FILES, *modal_backend.MODAL_IMAGE_FILES):
        dst = tmp_path / f
        dst.parent.mkdir(exist_ok=True, parents=True)
        dst.touch()
    original = [stamp(tmp_path) for stamp in (sandbox.sandbox_stamp, modal_backend.image_stamp)]
    (tmp_path / PROBE).write_text("# changed probe")
    for stamp, old in zip((sandbox.sandbox_stamp, modal_backend.image_stamp), original):
        assert old and stamp(tmp_path) and stamp(tmp_path) != old


def test_native_build_and_load(tmp_path):
    if not all(shutil.which(c) for c in ("gcc", "g++")):
        pytest.skip("local development environment without C/C++ toolchain")
    compiler_smoke.check_native(tmp_path)


def test_missing_compiler_is_fatal(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(FileNotFoundError):
        compiler_smoke.check_native(tmp_path)


def test_probe_does_not_accept_an_implicit_device():
    result = subprocess.run([sys.executable, "-I", "-B", str(ROOT / PROBE)], capture_output=True)
    assert result.returncode and b"expected cpu or cuda" in result.stderr


@pytest.mark.parametrize("device", ["cuda", "cpu"])
def test_eager_fallback_cannot_pass_compiler_probe(monkeypatch, device):
    metrics = SimpleNamespace(generated_kernel_count=7)

    def arange(n, **kwargs):
        assert n == 4096 and kwargs["device"] == device
        return 3

    def compare(actual, expected, **kwargs):
        assert actual == expected == 8

    torch = SimpleNamespace(arange=arange, float32=object(), compile=lambda fn, **kw: fn,
                            testing=SimpleNamespace(assert_close=compare))
    monkeypatch.setitem(sys.modules, "torch", torch)
    monkeypatch.setitem(sys.modules, "torch._inductor", SimpleNamespace(metrics=metrics))
    with pytest.raises(RuntimeError, match="did not generate"):
        compiler_smoke.check_torch(device)
