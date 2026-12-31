"""Build-time CPU check; repeat with cuda on each release candidate before rollout.

Only generated tensors. No job, model bundle, provider files or Hub connection.
Run as a script with python -I -B, not as a scoring stage.
"""
import ctypes
import os
from pathlib import Path
import subprocess
import sys
import sysconfig
import tempfile


def check_native(work: Path) -> None:
    # Triton's Python extension builder needs a C compiler AND the Python headers.
    # Inductor also needs a linkable C++ standard library. Check actual loading.
    for compiler, lang, source in (
        ("gcc", "c", "#include <Python.h>\nint answer(void) { return 42; }"),
        ("g++", "c++", '#include <string>\nextern "C" int answer() { return std::stoi("42"); }'),
    ):
        lib = work / f"{compiler}.so"
        subprocess.run([compiler, "-shared", "-fPIC", "-I", sysconfig.get_path("include"),
                        "-x", lang, "-", "-o", str(lib)], input=source, text=True,
                       check=True, timeout=60)
        if ctypes.CDLL(str(lib)).answer() != 42:
            raise RuntimeError(f"{compiler}: native library returned an incorrect result")


def check_torch(device: str) -> None:
    import torch
    from torch._inductor import metrics

    x = torch.arange(4096, dtype=torch.float32, device=device)
    before = metrics.generated_kernel_count
    compiled = torch.compile(lambda t: (t + 1) * 2, backend="inductor", fullgraph=True)
    torch.testing.assert_close(compiled(x), (x + 1) * 2, rtol=0, atol=0)
    if metrics.generated_kernel_count <= before:
        raise RuntimeError("Inductor did not generate a kernel")


if __name__ == "__main__":
    if sys.argv[1:] not in (["cpu"], ["cuda"]):
        raise SystemExit("expected cpu or cuda")
    if os.geteuid() == 0:
        os.setgroups([])
        os.setgid(65534)
        os.setuid(65534)
    with tempfile.TemporaryDirectory(dir="/tmp") as scratch:
        os.chdir(scratch)
        os.environ.update(HOME=scratch, TMPDIR=scratch, TORCHINDUCTOR_COMPILE_THREADS="1",
                          TORCHINDUCTOR_CACHE_DIR=scratch + "/inductor",
                          TRITON_CACHE_DIR=scratch + "/triton", XDG_CACHE_HOME=scratch + "/cache")
        check_native(Path(scratch))
        check_torch(sys.argv[1])
        os.chdir("/")
