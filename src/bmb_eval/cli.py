"""bmb-eval command line.

Providers need two commands: `connect` (once) and, rarely, `stop`.
Everything else is for troubleshooting, operators, or agents.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
import urllib.request
from dataclasses import replace
from pathlib import Path, PurePosixPath

import yaml

from . import approval, audit, enable_shared, leakage, progress, scaffold
from .config import save_yaml
from .sandbox import (ENGINES, detect_engine, engine_query, gpus_here, make as make_sandbox, sandbox_stamp,
                      stale_image_message)

IMAGE = "bmb-eval-sandbox:latest"


def _cfg(args):
    from .config import Config
    return Config.load(args.config)


def _repo_root() -> Path:
    """Directory holding sandbox/Dockerfile (the install directory)."""
    for d in [Path(os.environ.get("BMB_CONFIG", "config.yaml")).resolve().parent, Path.cwd(),
              *Path(__file__).resolve().parents]:
        if (d / "sandbox" / "Dockerfile").is_file():
            return d
    raise SystemExit("cannot find sandbox/Dockerfile; run from the bmb-eval directory")


# ------------------------------------------------------------------- setup

def cmd_init(args) -> None:
    cfg_path = Path(args.config)
    if cfg_path.exists() and not args.force:
        raise SystemExit(f"{cfg_path} exists (use --force to overwrite)")
    engine = args.engine
    if engine == "modal":
        raw = {
            "node_name": socket.gethostname().split(".")[0] + "-modal",
            "service_name": "bmb-eval-modal",
            "sandbox": {"backend": "modal"},
            "modal": {"environment": "bmb-eval", "app": "bmb-eval-sandbox", "profile": "biomodelbench",
                      "gpu": "H100", "max_gpus": 64, "max_jobs": 16},
            "alerts": {"webhook_url": None, "infra_failure_threshold": 3},
            "retain_bundles": False,
            "tasks": {},
        }
        save_yaml(cfg_path, raw)
        print(f"wrote {cfg_path}  (sandbox: Modal, environment bmb-eval; edit its modal: section, "
              "then run `bmb-eval modal-deploy`)")
        return
    if engine == "auto":
        engine = detect_engine()
        if engine is None:
            raise SystemExit(
                "No running container engine found. Install Podman:\n"
                "  Ubuntu/Debian:  sudo apt-get install -y podman\n"
                "  RHEL/Fedora:    sudo dnf install -y podman")
    runtime = "runsc" if engine in ENGINES and _has_gvisor(engine) else None

    raw = {
        "node_name": socket.gethostname().split(".")[0],
        "sandbox": {"backend": engine, "image": IMAGE, "runtime": runtime},
        "alerts": {"webhook_url": None, "infra_failure_threshold": 3},
        "retain_bundles": False,
        "tasks": {},
    }
    if engine == "local":
        raw["sandbox"]["i_understand_local_backend_is_not_isolated"] = True
    save_yaml(cfg_path, raw)
    print(f"wrote {cfg_path}  (sandbox: {engine}" + (", gVisor" if runtime else "") + ")")


def _has_gvisor(engine: str) -> bool:
    if engine == "docker":
        r = engine_query(["docker", "info", "--format", "{{json .Runtimes}}"])
        return r is not None and "runsc" in r.stdout
    return shutil.which("runsc") is not None


def _tag_loaded(engine: str, load_output: str, image: str) -> None:
    """Give the image just loaded the name the node uses. The hub exports it with Podman,
    which records it as localhost/bmb-eval-sandbox:latest; Podman finds that under the short
    name, Docker doesn't (it then reports the image missing and unstamped)."""
    loaded = re.findall(r"Loaded image(?:\(s\))?: *(\S+)", load_output)
    for name in loaded:
        if name != image and not name.startswith("sha256:"):
            subprocess.run([engine, "tag", name, image], check=True, capture_output=True)
            return


def cmd_build_image(args) -> None:
    """Load the prebuilt sandbox image from the hub if offered, else build it."""
    cfg = _cfg(args)
    engine = cfg.backend
    if engine == "modal":
        print("Modal backend: its image is built on Modal by `bmb-eval modal-deploy`")
        return
    if engine not in ENGINES:
        print("local backend: no image needed")
        return
    # One build at a time per machine and user: two `podman build`s of the same image at once
    # failed ("read/write on closed pipe") when tests connected nodes in parallel (2026-11-02);
    # the second waits, then finds the image current and skips.
    import fcntl
    lock = open(Path(tempfile.gettempdir()) / f"bmb-eval-image-{os.getuid()}.lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        _get_or_build_image(cfg, engine, args)
    finally:
        lock.close()


def _get_or_build_image(cfg, engine: str, args) -> None:
    # Updates (setup.sh) call this every time; skip the multi-GB download when the
    # image here was built from this very code (stamp label == SANDBOX_FILES digest).
    if make_sandbox(cfg).image_id() != "missing" and not stale_image_message(cfg):
        print("Sandbox image already current (built from this code); nothing to download")
        return
    if args.from_url:
        try:
            import hashlib
            with urllib.request.urlopen(args.from_url + ".sha256", timeout=60) as r:
                want = r.read().decode().split()[0]
            with tempfile.NamedTemporaryFile(suffix=".tar", dir=Path.home()) as f:
                h = hashlib.sha256()
                with urllib.request.urlopen(args.from_url, timeout=600) as r:
                    total = int(r.headers.get("Content-Length") or 0)
                    t0 = progress.step(
                        "Downloading the sandbox image models run in"
                        + (f" ({progress.human_bytes(total)})" if total else ""),
                        progress.transfer_estimate(total) if total else "a few minutes")
                    bar = progress.Bar("Sandbox image", total)
                    while chunk := r.read(8 << 20):
                        h.update(chunk)
                        f.write(chunk)
                        bar.update(len(chunk))
                    bar.close()
                f.flush()
                if h.hexdigest() != want:
                    raise ValueError("checksum mismatch")
                print(f"  Loading it into {engine} (a minute or two)...", flush=True)
                r = subprocess.run([engine, "load", "-i", f.name], check=True, capture_output=True, text=True)
                _tag_loaded(engine, r.stdout + r.stderr, cfg.image)
            progress.done(t0, "Sandbox image ready")
            return
        except Exception as e:
            print(f"prebuilt image unavailable ({type(e).__name__}: {e}); building locally instead")
    root = _repo_root()
    t0 = progress.step("Building the sandbox image models run in", "5-15 minutes the first time")
    subprocess.run([engine, "build", "-q", "--build-arg", f"BMB_SANDBOX_STAMP={sandbox_stamp(root)}",
                    "-t", IMAGE, "-f", str(root / "sandbox" / "Dockerfile"), str(root)], check=True)
    progress.done(t0, "Sandbox image ready")


# ----------------------------------------------------------------- connect

REASON_TEXT = {
    "null_not_allowed": "has empty values",
    "wrong_type": "has values of the wrong type (expected {type})",
    "non_finite": "has infinite or NaN values",
    "below_min": "has values below the allowed range",
    "above_max": "has values above the allowed range",
    "not_in_allowed_values": "has values that aren't in the allowed list",
}


def data_problems(t) -> list[str]:
    """Plain-language problems with a task's data files, or []."""
    import pandas as pd

    from .contract import check_frame
    c = t.contract
    out = []
    frames = {}
    for label, path, fields in (("inputs", t.inputs, c.inputs), ("answers", t.answers, c.answers)):
        if not path.exists():
            if out:
                continue
            out.append(f"Can't find your data file at {path}.")
            continue
        df = pd.read_parquet(path)
        if label == "inputs" and t.test_inputs and t.test_inputs.exists():
            # Split task: check both halves, or a bad value's detection depends on the split.
            df = pd.concat([df, pd.read_parquet(t.test_inputs)], ignore_index=True)
        frames[label] = df
        bad = check_frame(fields, df, strict_columns=False, key=c.key)
        if not bad:
            continue
        col, reason = bad
        if reason == "missing_column":
            out.append(f"Your data file has no column '{col}'. "
                       f"Columns found: {', '.join(map(str, df.columns))}.")
        elif reason == "duplicate_keys":
            out.append(f"Some IDs ('{col}') appear more than once in your data file.")
        else:
            ftype = next((f.type for f in fields if f.name == col), "")
            out.append(f"Column '{col}' in your data file "
                       + REASON_TEXT.get(reason, reason).format(type=ftype) + ".")
    if len(frames) == 2 and not out:
        ik = set(map(tuple, frames["inputs"][c.key].astype(str).to_numpy()))
        ak = set(map(tuple, frames["answers"][c.key].astype(str).to_numpy()))
        if ik != ak:
            out.append(f"The inputs and answers must list the same IDs: {len(ik - ak)} input "
                       f"rows have no answer and {len(ak - ik)} answers have no input row.")
    return out


def _user_path(p: str) -> Path:
    """Resolve a path the way the user typed it (install.sh changes directory)."""
    q = Path(p).expanduser()
    return q if q.is_absolute() else (Path(os.environ.get("BMB_CALLER_CWD", ".")) / q).resolve()


def _bind_task(cfg_path: Path, task: str, task_dir: Path, inputs: Path, answers: Path,
               inputs_dir: Path | None = None, answers_dir: Path | None = None,
               test_inputs_dir: Path | None = None) -> None:
    raw = yaml.safe_load(cfg_path.read_text()) or {}
    raw.setdefault("tasks", {})[task] = {
        "dir": str(task_dir.relative_to(cfg_path.parent)),
        "inputs": str(inputs), "answers": str(answers)}
    if inputs_dir:
        raw["tasks"][task]["inputs_dir"] = str(inputs_dir)
    if answers_dir:
        raw["tasks"][task]["answers_dir"] = str(answers_dir)
    if test_inputs_dir:
        raw["tasks"][task]["test_inputs_dir"] = str(test_inputs_dir)
    save_yaml(cfg_path, raw)


def _selftest_slice(cfg, task, samples, dest):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from .prepare import _inside, _link

    t = cfg.tasks[task]
    inputs = dest / "inputs"
    inputs.mkdir()
    pq.write_table(samples, inputs / "samples.parquet")
    for field in t.contract.inputs:
        if field.type == "file":
            for rel in samples[field.name].drop_null().unique().to_pylist():
                source = _inside(t.inputs_dir, rel) if t.inputs_dir else None
                if source is None or not source.is_file() or ".." in Path(rel).parts or "\\" in rel:
                    raise ValueError("unsafe self-test input reference")
                _link(source, inputs / rel)

    def key_column(table, key):
        col = table.column(key)
        if pa.types.is_dictionary(col.type):
            col = col.cast(col.type.value_type)  # supports both Array and ChunkedArray
        if pa.types.is_floating(col.type):
            # Match the scorer's pandas join on missing values. Arrow set lookup
            # compares float bits, so normalize signed zero as well.
            col = pc.if_else(pc.is_nan(col), pa.scalar(None, col.type),
                             pc.add(col, pa.scalar(0, col.type)))
        return col

    keys = t.contract.key
    def key_tuples(table):
        return zip(*(key_column(table, k).to_pylist() for k in keys))

    values = key_column(samples, keys[0]).unique()
    wanted = set(key_tuples(samples)) if len(keys) > 1 else None
    answers = dest / "answers.parquet"
    with pq.ParquetFile(t.answers) as original, pq.ParquetWriter(answers, original.schema_arrow) as writer:
        for batch in original.iter_batches(batch_size=65536):
            # Filter the first key in Arrow. Compare full tuples on the candidates
            # for composite keys so a cross-product of selected keys cannot match.
            part = batch.filter(pc.is_in(key_column(batch, keys[0]), value_set=values))
            if wanted is not None and len(part):
                part = part.filter(pa.array([row in wanted for row in key_tuples(part)]))
            if len(part):
                writer.write_batch(part)
    if cfg.backend == "bwrap":
        from .confidential import _traversable
        answers.chmod(0o600)
        (inputs / "samples.parquet").chmod(0o600)
        _traversable(dest)
    binding = replace(t, inputs=inputs / "samples.parquet",
                      inputs_dir=inputs if t.inputs_dir is not None else None, answers=answers)
    return replace(cfg, tasks={**cfg.tasks, task: binding})


def _gpu_not_run(cfg, task, failures) -> int:
    if failures is not None:
        failures.append("gpu_visible: not_run")
    print("  FAIL  gpu_visible    required validation GPU was not checked")
    audit.record(cfg.state_dir, "selftest", task=task, backend=cfg.backend, failed=1)
    return 1


def _selftest(cfg, task: str, verbose: bool, failures: list | None = None) -> int:
    """Run every attack; the number that weren't contained. `failures` collects each failed
    attack as '<name>: <outcome>' (fixed names and error codes, never data)."""
    import pyarrow.dataset as ds

    t = cfg.tasks[task]
    if task == enable_shared.TASK:
        cfg.validation_gpu_checked = None
    names = [f.name for f in t.contract.inputs]
    can_slice = (cfg.backend != "modal" and t.inputs.is_file() and t.answers.is_file()
                 and not t.contract.data.include)
    limit = 65 if can_slice else 1
    dataset = ds.dataset(t.inputs, format="parquet", partitioning="hive" if t.inputs.is_dir() else None)
    samples = dataset.head(limit, columns=None if can_slice else names,
                           batch_size=limit, batch_readahead=0, fragment_readahead=1)
    if not len(samples):
        if task == enable_shared.TASK and enable_shared.validation_gpu_key(cfg):
            return _gpu_not_run(cfg, task, failures)
        if verbose:
            print("  SKIP  (no validation rows to test with)")
        audit.record(cfg.state_dir, "selftest", task=task, backend=cfg.backend, failed=0, skipped=True)
        return 0
    first_row = samples.select(names).slice(0, 1).to_pandas().iloc[0].tolist()
    if len(samples) > 64:
        with tempfile.TemporaryDirectory(dir=cfg.state_dir, prefix=f"selftest-{task}-{os.getpid()}-") as tmp:
            subset = _selftest_slice(cfg, task, samples.slice(0, 64), Path(tmp))
            failed = _selftest_attacks(subset, task, verbose, first_row, failures)
            if task == enable_shared.TASK:
                cfg.validation_gpu_checked = subset.validation_gpu_checked
            return failed
    return _selftest_attacks(cfg, task, verbose, first_row, failures)


def _selftest_attacks(cfg, task, verbose, first_row, failures):
    from .redteam import ATTACKS, ENABLE_VALIDATION_GPU, bundle_bytes
    from .runner import Runner

    t = cfg.tasks[task]
    runner = Runner(cfg, send_alerts=False)
    local = cfg.backend == "local"
    # predict() receives absolute file paths, while the provider's table contains
    # relative ones. Check both representations of the actual first validation row.
    mount = t.inputs_dir if local else Path("/data/inputs")
    model_row = [mount / v if f.type == "file" and isinstance(v, str) and mount else v
                 for f, v in zip(t.contract.inputs, first_row)]
    markers = {json.dumps(" ".join(map(str, row)))[1:-1] for row in (first_row, model_row)}
    failed = 0
    runs = []
    # A GPU used only for finals can be absent until those jobs arrive. Enable
    # validation, in contrast, must prove CUDA works before recovery or intake.
    required = enable_shared.validation_gpu_key(cfg) if task == enable_shared.TASK else None
    if required and not enable_shared.validation_gpu_present(cfg, runner.sandbox):
        return _gpu_not_run(cfg, task, failures)
    for a in ATTACKS:
        limits = a.limits
        if a.gpu_only:
            split = "validation" if required else "test"
            gpus = t.contract.limits_for(split, sealed=cfg.sealed).gpus
            if not required and not (gpus and runner.sandbox.gpus_available()):
                continue
            limits = {**limits, "gpus": gpus}
            if required and a.name == "gpu_visible":
                a = replace(a, predict=ENABLE_VALIDATION_GPU)
        if a.backends and cfg.backend not in a.backends:
            continue
        if a.container_only and local:
            if verbose:
                print(f"  SKIP  {a.name:14s} {a.what} (local backend has no isolation)")
            continue
        runs.append((a, limits))
    if required and not any(a.name == "gpu_visible" and a.gpu_only and a.expect == "ok"
                            and not a.also for a, _ in runs):
        return _gpu_not_run(cfg, task, failures)
    for i, (a, limits) in enumerate(runs, 1):
        p = runner.evaluate(task, bundle_bytes(a), submitter="selftest", limits_override=limits)
        got = "ok" if p["status"] == "ok" else p["error"]["code"]
        if required and a.name == "gpu_visible" and p["status"] != "ok" and got == "ok":
            got = "invalid_result"
        payload = json.dumps(p)
        leaked = any(marker in payload for marker in markers)
        ok = (got == a.expect or got in a.also) and not leaked
        failed += not ok
        if not ok and failures is not None:
            failures.append(f"{a.name}: {'leaked' if leaked else got}")
        if verbose or not ok:
            why = "" if ok else f"  expected {a.expect}, got {got}" + (
                ", PRIVATE DATA IN PAYLOAD" if leaked else "")
            print(f"\r  {'PASS' if ok else 'FAIL'}  {a.name:14s} {a.what}{why}\033[K")
        if not verbose:
            progress.counter("Attacks blocked so far", i - failed, len(runs))
    audit.record(cfg.state_dir, "selftest", task=task, backend=cfg.backend, failed=failed)
    if required and not failed:
        cfg.validation_gpu_checked = required
    return failed


def _round(n: float) -> int:
    return max(1, int(round(n, -1) if n >= 100 else round(n)))


def _rows(n: float, n_rows: int) -> str:
    """'about 120 of your 7,343 rows (1.6%)', capped at all of them."""
    if n >= n_rows:
        return f"all {n_rows:,} rows"
    n = _round(n)
    return f"about {n:,.0f} of your {n_rows:,} rows ({n / n_rows:.1%})"


MIN_FREE_GB = 20     # below this, connect stops: models need room to download (tests set it to 0)


def hardware_problems(lim, root: Path, cfg=None) -> list[str]:
    out = gpu_problems(lim, cfg)
    if (shutil.disk_usage(root).free >> 30) < MIN_FREE_GB:
        out.append(f"Less than {MIN_FREE_GB} GB of disk is free; models need room to download.")
    return out


# The sandbox's PyTorch is built for CUDA 13 (sandbox/requirements.lock), which needs this
# NVIDIA driver or newer. With an older one CUDA reports no GPU inside the sandbox, and the
# self-test fails with a runtime error that doesn't say why.
MIN_NVIDIA_DRIVER = 580


def nvidia_driver() -> tuple[str, int] | None:
    """The oldest NVIDIA driver version on this machine, as ("570.86.15", 570); None if unknown."""
    if not shutil.which("nvidia-smi"):
        return None
    r = subprocess.run(["nvidia-smi", "--query-gpu=driver_version", "--format=csv,noheader"],
                       capture_output=True, text=True)
    found = [(v, int(m.group(1))) for v in r.stdout.split() if (m := re.match(r"(\d+)\.", v))]
    return min(found, key=lambda x: x[1]) if r.returncode == 0 and found else None


def gpu_problems(lim, cfg=None) -> list[str]:
    out = []
    if cfg is not None and cfg.backend == "modal":
        # Modal's GPUs, not this machine's: no driver, engine or device spec here to check.
        from .sandbox import SandboxRefused
        sb = make_sandbox(cfg)
        try:
            sb.request("predict", lim, lim.gpus)
        except SandboxRefused as e:
            out.append(f"Modal can't run this task's model as its contract asks: {e}.")
        if not lim.gpus:
            return out
        mem = sb.gpus_available()
        if len(mem) < lim.gpus:
            out.append(f"This task needs {lim.gpus} GPUs in one container; Modal gives at most {len(mem)}.")
        elif lim.gpu_memory_gb and min(mem) < lim.gpu_memory_gb:
            out.append(f"This task needs {lim.gpu_memory_gb} GB of GPU memory; {cfg.modal.gpu} has {min(mem)} GB.")
        return out
    if lim.gpus:
        mem = gpus_here()
        if mem and (d := nvidia_driver()) and d[1] < MIN_NVIDIA_DRIVER:
            out.append(f"This task needs NVIDIA driver {MIN_NVIDIA_DRIVER} or newer (the sandbox runs "
                       f"CUDA 13); this machine has {d[0]}. Update the driver, then run the same "
                       "command again.")
        if len(mem) < lim.gpus:
            out.append(f"This task needs {lim.gpus} NVIDIA GPU(s); found {len(mem)}."
                       + ("" if mem else " (If it has one, its driver may not be installed.)"))
        elif lim.gpu_memory_gb and min(sorted(mem)[-lim.gpus:]) < lim.gpu_memory_gb:
            out.append(f"This task needs {lim.gpu_memory_gb} GB of GPU memory; the GPU here has "
                       f"{max(mem)} GB.")
        if (v := podman_version()) and v < (4, 1) and not shutil.which("docker"):
            out.append(f"GPU tasks need Podman 4.1 or later (this machine has {'.'.join(map(str, v))}), "
                       "or Docker with the NVIDIA container toolkit.")
    return out


def podman_version() -> tuple | None:
    if not shutil.which("podman"):
        return None
    r = engine_query(["podman", "--version"])
    m = re.search(r"(\d+)\.(\d+)", r.stdout) if r else None
    return (int(m.group(1)), int(m.group(2))) if m else None


def conmon_version() -> tuple | None:
    """Podman's conmon, from `podman info` ("conmon version 2.0.25, commit: ...")."""
    if not shutil.which("podman"):
        return None
    r = engine_query(["podman", "info", "--format", "{{.Host.Conmon.Version}}"])
    m = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", r.stdout) if r else None
    return tuple(int(x) for x in m.groups(default="0")) if m else None


CONMON_MIN = (2, 1)


def engine_problems(backend: str) -> list[str]:
    """Container-engine bugs that would corrupt evaluations. Measured on Ubuntu 22.04
    (Podman 3.4.4, conmon 2.0.25) with our image: a container's stdout of a few MB or
    more arrives mostly missing (5 MB -> 377 KB), whatever the log driver, so a large
    task's predictions reach the validator cut off. The same Podman with a conmon 2.1
    binary delivers 20 MB intact."""
    if backend == "podman" and (v := conmon_version()) and v < CONMON_MIN:
        vs = ".".join(map(str, v))
        return [f"Podman's conmon here is {vs}; before 2.1 it loses most of a container's output once there "
                "is more than a megabyte or so of it, so a large task's predictions would arrive incomplete "
                "(Ubuntu 22.04 ships 2.0.25). "
                "Install conmon 2.1 or later: Ubuntu 24.04 has it. On 22.04, download conmon.amd64 from "
                "https://github.com/containers/conmon/releases to /usr/local/bin/conmon, make it executable, "
                "and tell Podman with:\n"
                "      mkdir -p ~/.config/containers && printf '[engine]\\nconmon_path = [\"/usr/local/bin/conmon\"]\\n' "
                ">> ~/.config/containers/containers.conf\n"
                "    (or install Docker instead). Then run the same command again."]
    return []


def disk_note(lim, root: Path) -> str | None:
    """Advice (not a blocker): large models need room to cache."""
    free_gb, want_gb = shutil.disk_usage(root).free >> 30, 2 * lim.max_bundle_gb
    if free_gb < want_gb:
        return (f"Note: {free_gb} GB of disk is free. Models for this task can be up to "
                f"{lim.max_bundle_gb} GB, so about {want_gb} GB free is recommended.")
    return None


def _summary(c, n_rows: int) -> str:
    from .prepare import describe_hidden, describe_inputs
    b = leakage.budget(c)
    lim = c.limits
    total = f", {lim.submissions_total} in total per agent" if lim.submissions_total else ""
    n_all = (lim.submissions_total or 0) + (c.split.total_finals if c.split else 0)
    rows = leakage.rows_recoverable(c, b.lifetime) if b.lifetime else None
    if rows is not None:
        hidden = describe_hidden(c)
        worst = (f"recover the {hidden} values of {_rows(rows, n_rows)}, across one agent's "
                 f"{n_all} evaluations (estimate, at about 3 significant digits per value)")
    elif b.lifetime and (n := leakage.values_recoverable(b.lifetime)) is not None:
        worst = (f"recover about {_round(n):,} of the hidden measured values in your data, across "
                 f"one agent's {n_all} evaluations (estimate, at about 3 significant digits per value)")
    else:
        worst = f"learn at most ~{b.per_submission:.0f} bits per evaluation"
    return "\n".join([
        f"  Task:                {c.title}",
        f"  Rows:                {n_rows:,}",
        f"  The model will see:  {describe_inputs(c)}",
        f"  Never shared:        {describe_hidden(c)}",
        f"  Evaluations:         at most {lim.submissions_per_day}/day per agent{total}",
        f"  What leaves:         only scores ({', '.join(m.name for m in c.metrics)}), "
        f"{c.decimals} decimals",
        textwrap.fill(f"a model built to extract data could {worst}", width=92,
                      initial_indent="  Worst case:          ", subsequent_indent=" " * 23),
        *([(f"  Held-out test set:   rows marked 'validation' in '{c.split.by_column}' are scored "
            f"during the benchmark; 'test' rows only for final evaluations "
            f"({c.split.describe_finals()})") if c.split.by_column else
           (f"  Held-out test set:   {c.split.validation_fraction:.0%} of rows scored during the "
            f"benchmark; the rest only for final evaluations ({c.split.describe_finals()})")]
          if c.split else []),
    ])



def write_task_files(files: dict, task_dir: Path) -> None:
    """Write a task package from the hub into task_dir: text files, or
    {"base64": ...} for binary ones, keyed by path relative to the task folder."""
    for name, body in files.items():
        parts = PurePosixPath(name).parts
        if not parts or name.startswith("/") or "\\" in name or any(p.startswith(".") for p in parts):
            raise SystemExit(f"unexpected file in task package: {name!r}")
        out = task_dir.joinpath(*parts)
        out.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(body, dict):
            out.write_bytes(base64.b64decode(body["base64"]))
        else:
            out.write_text(body)


class SetupSteps:
    """Which step a connect command is on. If it fails, BioModelBench is told the
    step and a fixed reason (never data, paths or error text) so we can help."""

    # Leaving these steps through an exit means this, unless a raise site says otherwise.
    EXIT_REASON = {"data_check": "data_problem", "review": "declined",
                   "hardware_check": "machine_not_ready", "selftest": "selftest_failed",
                   "gcloud_check": "gcloud_not_ready", "fetch_task": "hub_error",
                   "activate": "hub_error", "notify": "hub_error"}

    def __init__(self):
        self.step, self.reason, self.detail, self.hub, self.code = "start", None, "", None, None

    def at(self, step: str) -> None:
        self.step, self.reason, self.detail = step, None, ""

    def failed(self, e: BaseException) -> None:
        if not (self.hub and self.code) or (isinstance(e, SystemExit) and e.code in (None, 0)):
            return
        detail = ""
        if self.reason:
            reason, detail = self.reason, self.detail
        elif isinstance(e, KeyboardInterrupt):
            reason = "interrupted"
        elif "HTTPS certificate" in str(e):
            reason = "tls"
        elif type(e).__name__ == "GcloudError":
            reason = "gcloud_refused"
        elif isinstance(e, SystemExit):
            reason = self.EXIT_REASON.get(self.step, "stopped")
        else:
            reason, detail = "crashed", type(e).__name__
        from .node import HubAPI
        HubAPI(self.hub).report_setup(self.code, self.step, reason, detail)


def _activate_refusal(e) -> str:
    """The fixed detail a failed activation reports: which of the hub's refusals it was."""
    msg = str(e)
    if e.status is None:
        return "unreachable"
    if "already served" in msg:
        return "already_served"
    if "already used" in msg:
        return "code_refused"
    return f"http_{e.status}"


def cmd_connect(args) -> None:
    steps = SetupSteps()
    try:
        _connect(args, steps)
    except BaseException as e:
        steps.failed(e)
        raise


def _connect(args, steps: SetupSteps) -> None:
    from .config import Config
    from .node import HubAPI, HubError, parse_connect
    cfg_path = Path(args.config).resolve()
    root = cfg_path.parent
    # A bare code works on a machine that's already connected: use its hub.
    saved_hub = ((yaml.safe_load(cfg_path.read_text()) or {}).get("hub") or {}).get("url") \
        if cfg_path.exists() else None
    # ...or the hub of an earlier connect here that stopped (bad data, not approved).
    hub_file = root / "hub_url"
    if not saved_hub and hub_file.exists():
        saved_hub = hub_file.read_text().strip() or None
    hub_url, code = parse_connect(args.code, args.hub or saved_hub)
    steps.hub, steps.code = hub_url, code

    # 1. Fetch the task package. A node that already used this code (re-runs,
    #    updates) identifies itself, so the code keeps working for it.
    existing = (yaml.safe_load(cfg_path.read_text()) or {}) if cfg_path.exists() else {}
    secret = (existing.get("hub") or {}).get("secret")
    steps.at("fetch_task")
    try:
        pkg = HubAPI(hub_url, secret).enrollment(code)
    except HubError as e:
        raise SystemExit(f"Couldn't use that connect link: {e}")
    task = pkg["task"]
    print(f"Connecting to BioModelBench for task '{task}'...")
    root.mkdir(parents=True, exist_ok=True)
    hub_file.write_text(hub_url + "\n")

    # 2. Node config, sandbox image and task files.
    if not cfg_path.exists():
        cmd_init(argparse.Namespace(config=str(cfg_path), engine="auto", force=False))
    cfg = Config.load(cfg_path)
    steps.at("sandbox_image")
    if cfg.backend in ENGINES and (make_sandbox(cfg).image_id() == "missing" or stale_image_message(cfg)):
        cmd_build_image(argparse.Namespace(config=str(cfg_path), from_url=f"{hub_url}/sandbox-image.tar"))
    if stale := stale_image_message(cfg):
        raise SystemExit(f"\nCan't start: {stale}.\nIf the hub is still publishing a new image, "
                         "wait a few minutes and run the same command again.")
    task_dir = root / "tasks" / task
    task_dir.mkdir(parents=True, exist_ok=True)
    write_task_files(pkg["files"], task_dir)

    # 3. Their data (one table or a folder), split locally into what the model
    #    sees and the answers.
    from .contract import Contract
    from .prepare import DataError, apply_split, prepare
    steps.at("data_check")
    data_bytes = progress.size_of(_user_path(args.data)) if _user_path(args.data).exists() else 0
    t0 = progress.step(f"Checking your data ({progress.human_bytes(data_bytes)}) and preparing it "
                       "on this machine", progress.transfer_estimate(data_bytes, mb_per_s=25))
    try:
        contract = Contract.load(task_dir / "contract.yaml")
        inputs_dir, answers, n_rows = prepare(contract, _user_path(args.data),
                                              root / "private_data" / task)
        test_dir, split_counts = None, None
        if contract.split:
            # Held-out test set, chosen here on the provider's machine with a secret seed.
            inputs_dir, test_dir, n_val, n_test = apply_split(contract, answers.parent)
            split_counts = (n_val, n_test)
        _bind_task(cfg_path, task, task_dir, inputs_dir / "samples.parquet", answers, inputs_dir,
                   answers.parent / "answers_files" if (answers.parent / "answers_files").exists() else None,
                   test_dir)
        cfg = Config.load(cfg_path)
        if problems := data_problems(cfg.tasks[task]):
            raise DataError(problems)
    except DataError as e:
        print("\nThere's a problem with your data:")
        for p in e.problems:
            print(f"  • {p}")
        raise SystemExit("\nFix it and run the same command again.")
    progress.done(t0, f"Your data looks good ({n_rows:,} rows)")
    if split_counts:
        how = (f"by the '{contract.split.by_column}' column" if contract.split.by_column
               else "at random on this machine")
        print(f"✓ Split {how}: {split_counts[0]:,} validation rows (scored during "
              f"the benchmark), {split_counts[1]:,} test rows (held out for final evaluations)")

    if cfg.backend == "modal":
        # The model runs on Modal: the data it may see goes up now, so the self-test below
        # runs against exactly what will be approved.
        from .modal_sync import sync
        steps.at("modal_sync")
        t0 = progress.step("Uploading the prepared data to this node's Modal volumes", "minutes for large data")
        sync(cfg)
        progress.done(t0, "Data on Modal")

    steps.at("hardware_check")
    if problems := hardware_problems(cfg.tasks[task].contract.limits, root, cfg) + engine_problems(cfg.backend):
        print("\nThis machine isn't quite ready for this task:")
        for p in problems:
            print(f"  • {p}")
        raise SystemExit("\nPlease send this message to BioModelBench; we'll help sort it out.")

    final_lim = cfg.tasks[task].contract.limits_for("test")
    for p in gpu_problems(final_lim, cfg):
        # Not a blocker: validation runs on CPU; GPUs are needed by the final evaluations.
        print(f"  Note: {p} Final evaluations need it; everything else runs now.")
    if note := disk_note(final_lim, root):
        print(f"  {note}")

    # 4. Prove the sandbox holds on this machine, with this data.
    steps.at("selftest")
    t0 = progress.step("Testing this machine's security: running known attacks against the sandbox",
                       "1-3 minutes")
    if _selftest(cfg, task, verbose=False):
        raise SystemExit("\nThe security self-test failed, so nothing was started. "
                         "Please send the lines above to BioModelBench.")
    progress.done(t0, "Security self-test passed")

    # 5. Informed approval.
    steps.at("review")
    progress.step("Your review: what you're agreeing to")
    print("\n" + _summary(cfg.tasks[task].contract, n_rows) + "\n")
    if not args.yes and _ask("Approve and start? [y/N] ") not in ("y", "yes"):
            raise SystemExit("Not started. Nothing was shared. "
                             "Run the same command again whenever you're ready.")

    # 6. Lock, activate, run.
    steps.at("activate")
    fp = approval.approve(cfg)
    audit.record(cfg.state_dir, "approved", fingerprint=fp)
    api = HubAPI(hub_url, (cfg.hub or {}).get("secret"))
    try:
        creds = api.activate(code, cfg.node_name)
    except HubError as e:
        steps.reason, steps.detail = "hub_error", _activate_refusal(e)
        raise SystemExit(f"Couldn't finish connecting: {e}")
    raw = yaml.safe_load(cfg_path.read_text())
    hub = raw.get("hub") or {"url": hub_url}
    hub["node_id"] = creds["node_id"]
    if "secret" in creds:
        hub["secret"] = creds["secret"]
    raw["hub"] = hub
    # Remember how this task was connected, so `bmb-eval update` can re-run it.
    raw["tasks"][task].update(code=code, data=str(_user_path(args.data)),
                              package_version=int(pkg.get("version", 1)))
    save_yaml(cfg_path, raw)
    audit.record(cfg.state_dir, "connected", hub=hub_url, task=task, node_id=creds["node_id"],
                 version=int(pkg.get("version", 1)))
    from .node import pending_updates, updates_path
    pending = pending_updates(Config.load(cfg_path))
    if pending.pop(task, None) is not None:
        updates_path(Config.load(cfg_path)).write_text(json.dumps(pending))

    steps.at("start_service")
    if args.no_service:
        print(f"\n✓ Connected. Task '{task}' is live.")
        print(f"  Start the node with:  {root}/bmb-eval run")
    else:
        # "Connected" means the background node has actually reached BioModelBench. A
        # service that didn't start, or has no way out (proxy, firewall, certificate),
        # is found and reported now, not an hour later as a stalled setup.
        cfg = Config.load(cfg_path)
        t0 = progress.step("Starting the evaluator in the background and waiting for its first "
                           "check-in with BioModelBench", "a few seconds")
        since, audit_from = time.time() - 1, _audit_size(cfg)
        started, why = _install_service(cfg)
        if not started:
            steps.reason, steps.detail = "machine_not_ready", "service_install_failed"
            raise SystemExit(
                "\nCouldn't start the background service (systemd --user)"
                + (f":\n  {why}" if why else ".")
                + "\nYour approval is saved on this machine, but nothing is running yet. Start it with:\n"
                f"    {root}/bmb-eval run\nor send this message to BioModelBench and we'll help.")
        if problem := _wait_for_checkin(cfg, since, audit_from):
            steps.reason, steps.detail, text = problem
            raise SystemExit(text + "\nYour approval is saved on this machine; evaluations start as soon "
                             f"as the service reaches BioModelBench.\nCheck with:  {root}/bmb-eval status")
        progress.done(t0, "The node is running and has checked in with BioModelBench")
        print(f"\n✓ Connected. Task '{task}' is live.")
        print("  The node runs in the background and restarts on reboot. You can log out.")
    print(f"  Check on it:  {root}/bmb-eval status      Emergency stop:  {root}/bmb-eval stop")


def _ask(prompt: str) -> str:
    """Prompt on the terminal, even when stdin is the piped install script."""
    try:
        if sys.stdin.isatty():
            return input(prompt).strip().lower()
        # Separate handles: a tty isn't seekable, so "r+" fails.
        with open("/dev/tty", "w") as out, open("/dev/tty") as inp:
            out.write(prompt)
            out.flush()
            return inp.readline().strip().lower()
    except (OSError, EOFError):
        raise SystemExit("Run this in a terminal so you can approve it.")


def cmd_update(args) -> None:
    """Review and approve task updates from BioModelBench (no new code needed):
    re-runs the connect check for each updated task, with its saved code and data."""
    from .node import pending_updates
    cfg = _cfg(args)
    tasks = [args.task] if args.task else sorted(pending_updates(cfg))
    if not tasks:
        print("No updates from BioModelBench. Everything is up to date.")
        return
    for task in tasks:
        t = (cfg.raw.get("tasks") or {}).get(task) or {}
        if not t.get("code") or not t.get("data"):
            raise SystemExit(f"Task {task} was connected before updates were supported; "
                             "run the original connect command from BioModelBench's email once.")
        print(f"Reviewing BioModelBench's update to task '{task}'...\n")
        cmd_connect(argparse.Namespace(config=args.config, code=t["code"], data=t["data"],
                                       hub=cfg.hub.get("url"), yes=args.yes,
                                       no_service=args.no_service))


CHECKIN_WAIT_S = 120     # the node's first hello is immediate; a black-holed connection gives up at 60 s
# What the connecting shell may need to reach the hub, which a systemd user service wouldn't inherit.
SERVICE_ENV = ("HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "https_proxy", "http_proxy", "no_proxy",
               "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
               # A Modal node's credentials stay in ~/.modal.toml; these only say which profile.
               "MODAL_PROFILE", "MODAL_CONFIG_PATH")
DRAIN_MARGIN_S = 300     # systemd's stop timeout beyond drain_timeout_s: the node stops itself first


def _install_service(cfg) -> tuple[bool, str]:
    """Install and start the node as a systemd user service. (False, why) when this
    machine can't: no systemd, or no user session (a bare SSH login on some servers)."""
    if platform.system() != "Linux" or not shutil.which("systemctl"):
        return False, "this machine has no systemd"
    exe = shutil.which("bmb-eval") or f"{sys.executable} -m bmb_eval.cli"
    env = "".join(f'Environment="{k}={os.environ[k]}"\n' for k in SERVICE_ENV
                  if os.environ.get(k) and not any(c in os.environ[k] for c in '"\n'))
    name = cfg.service_name
    unit = Path.home() / f".config/systemd/user/{name}.service"
    unit.parent.mkdir(parents=True, exist_ok=True)
    # PYTHONUNBUFFERED: the service's stdout is a pipe to the journal, which Python
    # block-buffers, so the node's output reached `journalctl` kilobytes late or never.
    before = unit.read_text() if unit.exists() else None
    # A Modal node replaces its worker without a gap on SIGHUP (handoff.py).
    reload = "ExecReload=/bin/kill -HUP $MAINPID\n" if cfg.backend == "modal" else ""
    unit.write_text(f"""[Unit]
Description=BioModelBench evaluation node
After=network-online.target

[Service]
WorkingDirectory={cfg.path.parent}
Environment=BMB_CONFIG={cfg.path}
Environment=PYTHONUNBUFFERED=1
{env}ExecStart={exe} --config {cfg.path} run
{reload}Restart=always
RestartSec=10
# A stop or restart drains: the node finishes the evaluations it is running, then exits.
# SIGTERM goes to the node alone: by default every process of the unit gets it, and the
# sandboxes running those evaluations would die of it. systemd waits a little longer than
# the node's own limit, then kills whatever is left.
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec={cfg.drain_timeout_s + DRAIN_MARGIN_S}

[Install]
WantedBy=default.target
""")
    subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True)
    r = subprocess.run(["systemctl", "--user", "enable", "--now", name], capture_output=True, text=True)
    if r.returncode != 0:
        return False, (r.stderr or r.stdout or "").strip()
    if reload and before == unit.read_text() and _service_state(name) == "active":
        subprocess.run(["systemctl", "--user", "reload", name], capture_output=True)
        return True, ""
    if _service_state(name) == "active":
        print(f"  Restarting {name}: it first finishes the evaluations it is running "
              f"(at most {cfg.drain_timeout_s // 60} min).", flush=True)
    subprocess.run(["systemctl", "--user", "restart", name], capture_output=True)
    user = os.environ.get("USER", "")
    if subprocess.run(["loginctl", "enable-linger", user], capture_output=True).returncode != 0:
        print(f"  NOTE: so the node keeps running after you log out, run once:\n"
              f"    sudo loginctl enable-linger {user}")
    return True, ""


def _audit_size(cfg) -> int:
    p = cfg.state_dir / "audit.jsonl"
    return p.stat().st_size if p.exists() else 0


def _audit_events_since(cfg, offset: int) -> list[dict]:
    p = cfg.state_dir / "audit.jsonl"
    if not p.exists():
        return []
    with p.open("rb") as f:
        f.seek(offset)
        lines = f.read().decode(errors="replace").splitlines()
    out = []
    for line in lines:
        try:
            out.append(json.loads(line))
        except ValueError:
            pass
    return out


def _service_state(name: str = "bmb-eval") -> str:
    if not shutil.which("systemctl"):
        return "unknown"
    r = subprocess.run(["systemctl", "--user", "is-active", name], capture_output=True, text=True)
    return r.stdout.strip() or "unknown"


def _service_log(n: int = 20, name: str = "bmb-eval") -> str:
    if not shutil.which("journalctl"):
        return ""
    r = subprocess.run(["journalctl", "--user", "-u", name, "-n", str(n), "--no-pager"],
                       capture_output=True, text=True)
    return r.stdout.strip()


def _wait_for_checkin(cfg, since: float, audit_from: int) -> tuple[str, str, str] | None:
    """Wait for the background node's first check-in with the hub (it touches
    state/last_checkin). None once it has. Otherwise what to report to the hub
    (reason, detail: fixed words only) and what to tell the provider, from the
    node's own audit log and systemd."""
    from .node import checkin_path
    marker = checkin_path(cfg)
    deadline = time.monotonic() + CHECKIN_WAIT_S
    while time.monotonic() < deadline:
        try:
            if marker.stat().st_mtime >= since:
                return None
        except OSError:          # not written yet
            pass
        time.sleep(1)
    events = [e for e in _audit_events_since(cfg, audit_from)
              if e.get("event") in ("hub_unreachable", "hello_rejected")]
    if events:
        e, err = events[-1], str(events[-1].get("error", ""))
        if e["event"] == "hello_rejected":
            return ("hub_error", "hello_rejected",
                    f"\nThe background service is running, but BioModelBench rejected its check-in "
                    f"(HTTP {e.get('status')}): {err}\nPlease send this message to BioModelBench.")
        if "certificate" in err.lower() or "ssl" in err.lower():
            return ("tls", "certificate",
                    f"\nThe background service started, but can't verify BioModelBench's HTTPS "
                    f"certificate:\n  {err}\nIf your network inspects HTTPS with its own certificate "
                    "authority, point SSL_CERT_FILE at its certificate in this shell and run the same "
                    "command again; the service takes the setting from here.")
        return ("hub_error", "unreachable",
                f"\nThe background service started, but can't reach BioModelBench:\n  {err}\n"
                "If this machine reaches the internet through a proxy, set HTTPS_PROXY in this shell "
                "and run the same command again; the service takes the setting from here. Otherwise "
                f"this machine needs outbound HTTPS to {(cfg.hub or {}).get('url', 'the hub')}.")
    state = _service_state(cfg.service_name)
    if state != "active":
        log = _service_log(name=cfg.service_name)
        return ("crashed", "service_exited",
                f"\nThe background service isn't running (systemd says: {state})."
                + (f" Its last log lines:\n{log}" if log else "")
                + "\nPlease send this message to BioModelBench.")
    return ("stopped", "no_checkin",
            f"\nThe background service is running, but hasn't checked in with BioModelBench after "
            f"{CHECKIN_WAIT_S} seconds. Its log:  journalctl --user -u {cfg.service_name} -n 30\n"
            "Please send it to BioModelBench.")


def cmd_install_service(args) -> None:
    cfg = _cfg(args)
    ok, why = _install_service(cfg)
    if not ok:
        raise SystemExit(f"could not install a systemd user service ({why}); use `bmb-eval run`")
    print(f"service installed; logs: journalctl --user -u {cfg.service_name} -f")


def cmd_run(args) -> None:
    from .node import Worker
    cfg = _cfg(args)
    if cfg.backend == "modal" and not args.worker:
        from .handoff import Supervisor
        return Supervisor(cfg.path, cfg.state_dir).run()
    if not Worker(cfg).run_forever():
        # Stopped before its jobs finished: their threads may be inside Modal or a sandbox
        # call that interpreter shutdown would wait on. The next start re-runs them.
        sys.stdout.flush()
        os._exit(1)


# ------------------------------------------------------------- day to day

def cmd_status(args) -> None:
    from .store import Store
    cfg = _cfg(args)
    ok, n, msg = audit.verify(cfg.state_dir)
    running = subprocess.run(["systemctl", "--user", "is-active", cfg.service_name],
                             capture_output=True, text=True).stdout.strip() if shutil.which("systemctl") else "?"
    from . import release
    print(f"version     {release.describe(cfg.path.parent)}")
    print(f"connected   {cfg.hub.get('url', 'NO (run the connect command)')}")
    print(f"service     {running}")
    from .node import pending_updates
    for task, version in pending_updates(cfg).items():
        print(f"update      task {task} has a new version ({version}) from BioModelBench: "
              "run `bmb-eval update` to review it")
    for line in _accepting_lines(cfg):
        print(f"accepting   {line}")
    print(f"sandbox     {cfg.backend}{' + gVisor' if cfg.runtime else ''}"
          + (f" (environment {cfg.modal.environment}, up to {cfg.modal.max_gpus} {cfg.modal.gpu}s)"
             if cfg.backend == "modal" else ""))
    print(f"audit log   {n} entries, {msg}")
    counts = Store(cfg.state_dir).summary()
    for task in cfg.tasks:
        c = counts.get(task, {})
        print(f"task        {task}: {c.get('done', 0)} evaluated, "
              f"{c.get('queued', 0) + c.get('running', 0)} in progress")
    if recent := recent_events(cfg.state_dir, STATUS_EVENTS):
        print("recent      (all of it: bmb-eval logs)")
        for e in recent:
            print("  " + format_event(e))


def _live(cfg) -> dict | None:
    """What the running node last said about itself; None when it hasn't for a minute."""
    from .node import live_path
    try:
        live = json.loads(live_path(cfg).read_text())
        return live if time.time() - live["ts"] < 60 else None
    except (OSError, ValueError, KeyError):
        return None


def _accepting_lines(cfg) -> list[str]:
    live = _live(cfg)
    if live is None:
        return ["UNKNOWN: the node hasn't reported for over a minute (is the service running? bmb-eval logs)"]
    if live["why"]:
        return [f"NO: {live['why']}"]
    blocked, now = live["blocked"], time.time()
    if live["paused_until"] > now:
        return [f"NO: Modal keeps failing; trying again in {(live['paused_until'] - now) / 60:.0f} min"]
    out = [("yes" if live["accepting"] else "NO") + (f", except {len(blocked)} task(s):" if blocked else "")]
    out += [f"  {t}: {why}" for t, why in sorted(blocked.items())]
    return out + [f"  {t}: paused {(u - now) / 60:.0f} min after Modal lost its evaluation"
                  for t, u in sorted(live["tasks_paused"].items()) if u > now]


STATUS_EVENTS = 8
HIDDEN_FIELDS = ("prev", "hash")       # the audit chain, not news


def recent_events(state_dir: Path, n: int, kinds: list[str] | None = None) -> list[dict]:
    """The last n events (of these kinds, if given) in the node's audit log, oldest first."""
    from collections import deque
    p = state_dir / "audit.jsonl"
    if not p.exists():
        return []
    with p.open(errors="replace") as f:
        # Only the kept lines are parsed: the log grows by every run and check-in problem.
        lines = deque((line for line in f if not kinds or any(f'"{k}"' in line for k in kinds)),
                      maxlen=None if kinds else n)
    out = []
    for line in lines:
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if not kinds or e.get("event") in kinds:
            out.append(e)
    return out[-n:]


def format_event(e: dict, full: bool = False) -> str:
    """'2026-11-01 17:02:03  run  task=x status=ok ...', one line for people: hashes
    shortened to 12 characters and the line to 160, unless full."""
    def value(v):
        if not isinstance(v, str):
            return json.dumps(v)
        return v[:12] if not full and re.fullmatch(r"[0-9a-f]{64}", v) else v
    fields = " ".join(f"{k}={value(v)}" for k, v in e.items() if k not in ("ts", "event", *HIDDEN_FIELDS))
    line = f"{str(e.get('ts', '')).replace('T', ' ').rstrip('Z')}  {e.get('event', '?'):<18} {fields}".rstrip()
    return line if full or len(line) <= 160 else line[:157] + "..."


def cmd_logs(args) -> None:
    """The node's own record of what it did: the service prints little to the journal."""
    cfg = _cfg(args)

    def show(events):
        for e in events:
            if not args.event or e.get("event") in args.event:
                print(format_event(e, args.full), flush=True)
    show(recent_events(cfg.state_dir, args.n, args.event))
    p = cfg.state_dir / "audit.jsonl"
    offset = p.stat().st_size if p.exists() else 0
    while args.follow:
        try:
            time.sleep(1)
        except KeyboardInterrupt:
            return
        if not p.exists():
            continue
        with p.open("rb") as f:
            f.seek(offset)
            chunk = f.read()
        done = chunk[:chunk.rfind(b"\n") + 1]      # a line still being written waits
        offset += len(done)
        show(json.loads(line) for line in done.decode(errors="replace").splitlines() if line.strip())


def cmd_stop(args) -> None:
    from . import alerts
    from .node import paused_path
    cfg = _cfg(args)
    paused_path(cfg).write_text("paused\n")
    n = make_sandbox(cfg).kill_all()
    audit.record(cfg.state_dir, "stopped", killed=n)
    alerts.send(cfg, "control", f"stopped by operator; {n} running evaluation(s) killed")
    print(f"Stopped. No new evaluations will run ({n} running one(s) killed).\n"
          f"Resume any time with: bmb-eval resume")


def cmd_resume(args) -> None:
    from .node import paused_path
    cfg = _cfg(args)
    paused_path(cfg).unlink(missing_ok=True)
    audit.record(cfg.state_dir, "resumed")
    print("Resumed.")


def cmd_approve(args) -> None:
    cfg = _cfg(args)
    if cfg.backend == "modal":
        # What is approved is the data as uploaded. Approving a changed file that wasn't
        # uploaded left the node refusing all work for 33 minutes (2026-12-26).
        from .modal_sync import sync, unsynced
        if tasks := unsynced(cfg):
            print(f"  uploading the changed data of {', '.join(tasks)} to Modal")
            sync(cfg)
    changed = approval.diff(cfg)
    for d in changed:
        print("  changed:", d)
    fp = approval.approve(cfg)
    audit.record(cfg.state_dir, "approved", fingerprint=fp)
    print("Approved.")
    if _live(cfg) is None:
        print("The node isn't running; it will use these settings when it starts.")
        return
    if cfg.backend == "modal" and any(not d.startswith("tasks.") for d in changed):
        # The running worker keeps the code and sandbox it started with.
        print("  replacing the running worker with one on the approved code")
        subprocess.run(["systemctl", "--user", "reload", cfg.service_name], capture_output=True)
    lock, deadline = approval.lock_path(cfg).stat().st_mtime_ns, time.monotonic() + APPROVE_WAIT_S
    while time.monotonic() < deadline:
        live = _live(cfg)
        if live and (live["config_seen"] or [0])[0] == lock:
            break
        time.sleep(1)
    else:
        print("The running node hasn't taken this up yet; check with `bmb-eval status`.")
        return
    for line in _accepting_lines(cfg):
        print(f"accepting   {line}")


APPROVE_WAIT_S = 90        # the running node looks at its approval every 30 s


# ------------------------------------------------------------ troubleshoot

def cmd_check(args) -> None:
    cfg = _cfg(args)
    errors, warnings = [], []
    if cfg.backend == "local":
        errors.append("sandbox.backend is local: submitted code would NOT be isolated")
    elif cfg.backend == "modal":
        from .modal_sync import drift, verify
        if stale := stale_image_message(cfg):
            errors.append(stale)
        else:
            from .modal_sync import ModalCheckError
            try:
                errors += [f"Modal: {t}: {p}" for t, p in {**verify(cfg), **drift(cfg)}.items()]
            except ModalCheckError as e:
                warnings.append(f"Modal: couldn't check the volumes ({e})")
    elif (r := engine_query([cfg.backend, "info"])) is None or r.returncode != 0:
        errors.append(f"{cfg.backend} is not running" + (" (it didn't answer within a minute)" if r is None else ""))
    elif make_sandbox(cfg).image_id() == "missing":
        errors.append(f"sandbox image {cfg.image} missing (bmb-eval build-image)")
    elif stale := stale_image_message(cfg):
        errors.append(stale)
    elif not cfg.runtime:
        warnings.append("gVisor not configured (optional hardening; see docs/PROVIDER_SETUP.md)")
    disk_gb = shutil.disk_usage(next(p for p in (cfg.blob_dir, *cfg.blob_dir.parents) if p.exists())).total >> 30
    if cfg.cache_gb > disk_gb:
        warnings.append(f"cache_gb is {cfg.cache_gb} but the disk holding {cfg.blob_dir} has {disk_gb} GB: "
                        "the disk fills before the cache evicts anything (leave cache_gb out for "
                        "half the disk, up to 300)")
    for tid, t in cfg.tasks.items():
        print(f"\n== {tid}")
        errors += [f"{tid}: {p}" for p in data_problems(t)]
        print("   " + leakage.describe(t.contract).replace("\n", "\n   "))
        if leakage.budget(t.contract).per_submission == float("inf"):
            errors.append(f"{tid}: a metric has no min/max bounds")
    print()
    for w in warnings:
        print(f"WARN  {w}")
    for e in errors:
        print(f"FAIL  {e}")
    if approval.diff(cfg):
        print("NOTE  settings not yet approved (bmb-eval approve)")
    if errors:
        sys.exit(1)
    print("check passed")


def cmd_selftest(args) -> None:
    cfg = _cfg(args)
    task = args.task or next(iter(cfg.tasks), None)
    if task is None:
        print("no task connected yet; the self-test runs when you connect")
        return
    print(f"security self-test (task {task!r}, sandbox {cfg.backend}"
          + (" + gVisor" if cfg.runtime else "") + ")")
    failed = _selftest(cfg, task, verbose=True)
    if cfg.backend == "local":
        print("\nlocal backend: isolation NOT tested and NOT present.")
    if failed:
        print(f"\n{failed} check(s) failed. Please send this output to BioModelBench.")
        sys.exit(1)
    print("\nall checks passed")


def cmd_modal_deploy(args) -> None:
    from .modal_backend import deploy
    cfg = _cfg(args)
    if cfg.backend != "modal":
        raise SystemExit("this node's sandbox.backend isn't modal")
    t0 = progress.step(f"Building the sandbox image on Modal (environment {cfg.modal.environment})",
                       "a few minutes")
    rec = deploy(cfg)
    progress.done(t0, f"Modal image {rec['image_id']} (stamp {rec['stamp']})")
    print("Run `bmb-eval approve` (the image id is part of what you approve).")


def cmd_modal_sync(args) -> None:
    from .modal_sync import drift, sync, verify
    cfg = _cfg(args)
    if cfg.backend != "modal":
        raise SystemExit("this node's sandbox.backend isn't modal")
    if not args.verify:
        sync(cfg, relist=True)
        print("Synced. Run `bmb-eval approve` to accept the uploaded data.")
    from .modal_sync import ModalCheckError
    try:
        problems = {**verify(cfg), **drift(cfg)}
    except ModalCheckError as e:
        print(f"Couldn't check every volume (Modal didn't answer: {e}). Nothing found differs; "
              "run it again later. Volumes checked so far aren't listed again for an hour.")
        sys.exit(2)
    for t, p in problems.items():
        print(f"   {t}: {p}")
    if args.verify and problems:
        sys.exit(1)
    if args.verify:
        print("The volumes on Modal match the approved manifest.")


def cmd_eval(args) -> None:
    from .bundle import pack_dir
    from .runner import Runner
    cfg = _cfg(args)
    p = Path(args.bundle)
    data = pack_dir(p) if p.is_dir() else p.read_bytes()
    print(json.dumps(Runner(cfg).evaluate(args.task, data, submitter="operator"), indent=2))


def cmd_contract(args) -> None:
    print(json.dumps(_cfg(args).tasks[args.task].contract.public(), indent=2))


def cmd_check_task(args) -> None:
    from .taskcheck import check
    if check(Path(args.task_dir), _user_path(args.data) if args.data else None, n=args.n, seed=args.seed):
        sys.exit(1)


def cmd_audit(args) -> None:
    ok, n, msg = audit.verify(_cfg(args).state_dir)
    print(f"{n} entries: {msg}")
    sys.exit(0 if ok else 1)


# ------------------------------------------------------------------- agent

def _load_public(path: str):
    from .contract import Contract
    return Contract.from_dict(json.loads(Path(path).read_text()), public=True)


def cmd_submit(args) -> None:
    from .client import Client
    token = args.token or os.environ.get("BMB_TOKEN")
    if not token:
        raise SystemExit("pass --token or set BMB_TOKEN")
    c = Client(args.hub, token)
    res = (c.submit(args.task, args.bundle, partial_after_s=args.partial_after) if args.wait
           else c.submit_async(args.task, args.bundle))
    print(json.dumps(res, indent=2))


def cmd_synth(args) -> None:
    from .prepare import synth_files
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    df = synth_files(_load_public(args.contract), args.n, out)
    print(f"wrote a synthetic inputs folder to {out} ({len(df)} samples)")


# Where the agents' images keep a copy of the sandbox image's Python environment.
DRYRUN_PYTHON = Path("/opt/bmb/sandbox/bin/python")


def cmd_dryrun(args) -> None:
    """Run predict + validate on synthetic inputs, unisolated, with full logs.
    For agents iterating on a bundle before spending a private evaluation.

    The bundle runs as on a node: in a Python with only the sandbox image's packages
    (DRYRUN_PYTHON, sandbox/requirements.lock) and nothing from this one, from an empty
    folder that is also its home and wheel folder, so no earlier run, download cache or
    module beside the bundle can stand in for something it doesn't ship."""
    from .prepare import synth_files
    from .sandbox import LocalSandbox, Mount
    c = _load_public(args.contract)
    bundle = Path(args.bundle).resolve()
    if links := [str(p.relative_to(bundle)) for p in bundle.rglob("*") if p.is_symlink()]:
        raise SystemExit("symlinks aren't part of a submitted model; replace them with the files themselves "
                         f"(cp -rL): {', '.join(sorted(links)[:5])}{' ...' if len(links) > 5 else ''}")
    python = args.python
    if not python and DRYRUN_PYTHON.exists():
        python = str(DRYRUN_PYTHON)
    if not python:
        python = sys.executable
        print(f"note: running in this Python ({platform.python_version()}), not the sandbox's: a package "
              "that is installed here but not shipped in wheels/ goes unnoticed", file=sys.stderr)
    with tempfile.TemporaryDirectory() as tmp:
        inputs_dir = Path(tmp) / "inputs"
        inputs_dir.mkdir()
        synth_files(c, args.n, inputs_dir)
        if c.data.include:
            print("note: pass-through files are empty placeholders in a dry run: "
                  + ", ".join(i["path"] for i in c.data.include), file=sys.stderr)
        contract_file = Path(tmp) / "contract.json"
        contract_file.write_text(json.dumps(c.public()))
        inputs = inputs_dir / "samples.parquet"
        cm = Mount("BMB_CONTRACT_FILE", contract_file, "")
        code, home = Path(tmp) / "code", Path(tmp) / "home"
        shutil.copytree(Path(__file__).parent, code / "bmb_eval", ignore=shutil.ignore_patterns("__pycache__"))
        home.mkdir()
        nowhere = "http://127.0.0.1:9"      # the sandbox has no network
        env = {"PYTHONPATH": str(code), "PYTHONDONTWRITEBYTECODE": "1", "PIP_NO_INDEX": "1",
               "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "HOME": str(home), "TMPDIR": str(home),
               "PATH": os.pathsep.join([str(Path(python).parent), "/usr/local/bin", "/usr/bin", "/bin"]),
               **{v: nowhere for v in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY")},
               "no_proxy": "localhost,127.0.0.1"}
        lim = c.limits_for("test" if args.final else "validation")
        sb = LocalSandbox(python, cwd=home)
        r = sb.run(name="dryrun-predict", entry="predict", env=env, limits=lim,
                   mounts=[Mount("BMB_BUNDLE", bundle, ""), Mount("BMB_INPUTS_DIR", inputs_dir, ""), cm],
                   timeout_s=lim.predict_timeout_s, stdout_cap=lim.max_predictions_mb << 20)
        sys.stderr.write(r.stderr)
        if r.exit_code != 0 or r.timed_out or r.stdout_overflow or not r.stdout:
            raise SystemExit(f"predict failed: exit={r.exit_code} timed_out={r.timed_out} "
                             f"overflow={r.stdout_overflow} bytes={len(r.stdout)}")
        v = sb.run(name="dryrun-validate", entry="validate", env=env, limits=lim,
                   mounts=[Mount("BMB_INPUTS", inputs, ""), cm], stdin=r.stdout,
                   timeout_s=lim.validate_timeout_s, stdout_cap=lim.max_predictions_mb << 20)
        if v.exit_code != 0:
            sys.stderr.write(v.stderr)
            raise SystemExit(f"predictions rejected: {v.stdout.decode(errors='replace')}")
    print(f"ok: predict ran in {r.seconds}s and its predictions pass the contract "
          f"({args.n} synthetic rows). Metrics need the private node.")


# -------------------------------------------------------------------- main

def main(argv=None) -> None:
    ap = argparse.ArgumentParser(
        prog="bmb-eval",
        description="BioModelBench evaluation node. Providers: `connect` once; "
                    "`status`, `stop`, `resume` as needed.")
    ap.add_argument("--config", default=os.environ.get("BMB_CONFIG", "config.yaml"))
    sub = ap.add_subparsers(dest="cmd", required=True, metavar="command")

    # Providers
    p = sub.add_parser("connect", help="connect this machine using the code BioModelBench sent you")
    p.add_argument("code", help="XXXX-XXXX-XXXX, or https://<hub>/c/XXXX-XXXX-XXXX")
    p.add_argument("--data", required=True, help="your data: one table (.csv, .tsv, .parquet) or a folder")
    p.add_argument("--hub", default=os.environ.get("BMB_HUB"), help=argparse.SUPPRESS)
    p.add_argument("--yes", action="store_true", help="approve without asking")
    p.add_argument("--no-service", action="store_true", help="don't install the background service")
    p.set_defaults(fn=cmd_connect)
    sub.add_parser("status", help="is everything running?").set_defaults(fn=cmd_status)
    sub.add_parser("stop", help="emergency stop: refuse new work, kill running evaluations"
                   ).set_defaults(fn=cmd_stop)
    sub.add_parser("resume", help="undo stop").set_defaults(fn=cmd_resume)
    p = sub.add_parser("logs", help="what the node did recently (its audit log, readable)")
    p.add_argument("-n", type=int, default=40, help="how many events (default 40)")
    p.add_argument("-f", "--follow", action="store_true", help="keep printing new events")
    p.add_argument("--event", action="append", help="only this kind of event (repeatable), e.g. run")
    p.add_argument("--full", action="store_true", help="don't shorten long lines")
    p.set_defaults(fn=cmd_logs)
    sub.add_parser("approve", help="accept changed settings").set_defaults(fn=cmd_approve)
    p = sub.add_parser("update", help="review and approve task updates from BioModelBench")
    p.add_argument("task", nargs="?", help="only this task (default: every task with an update)")
    p.add_argument("--yes", action="store_true", help="approve without asking")
    p.add_argument("--no-service", action="store_true", help=argparse.SUPPRESS)
    p.set_defaults(fn=cmd_update)

    # Setup and troubleshooting
    p = sub.add_parser("init", help="(setup) write config.yaml")
    p.add_argument("--engine", default="auto", choices=["auto", *ENGINES, "local", "modal"])
    p.add_argument("--force", action="store_true")
    p.set_defaults(fn=cmd_init)
    p = sub.add_parser("build-image", help="(setup) get or build the sandbox image")
    p.add_argument("--from", dest="from_url", help="URL of a prebuilt image tarball")
    p.set_defaults(fn=cmd_build_image)
    p = sub.add_parser("run", help="(service) run the node in the foreground")
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)   # one of handoff.Supervisor's
    p.set_defaults(fn=cmd_run)
    sub.add_parser("install-service", help="(service) reinstall the background service"
                   ).set_defaults(fn=cmd_install_service)
    sub.add_parser("check", help="(troubleshoot) check data, sandbox, leakage budget"
                   ).set_defaults(fn=cmd_check)
    p = sub.add_parser("selftest", help="(troubleshoot) run attack bundles against the sandbox")
    p.add_argument("--task")
    p.set_defaults(fn=cmd_selftest)
    sub.add_parser("modal-deploy", help="(Modal node) build the sandbox image on Modal"
                   ).set_defaults(fn=cmd_modal_deploy)
    p = sub.add_parser("modal-sync", help="(Modal node) upload prepared task data to Modal volumes")
    p.add_argument("--verify", action="store_true", help="only check the volumes against the manifest")
    p.set_defaults(fn=cmd_modal_sync)
    p = sub.add_parser("eval", help="(troubleshoot) evaluate a bundle locally")
    p.add_argument("task")
    p.add_argument("bundle")
    p.set_defaults(fn=cmd_eval)
    p = sub.add_parser("audit", help="(troubleshoot) verify the audit log")
    p.add_argument("action", choices=["verify"])
    p.set_defaults(fn=cmd_audit)
    p = sub.add_parser("check-task", help="(operator) run a task folder's scorer on synthetic data "
                       "and edge cases before any provider connects")
    p.add_argument("task_dir", help="folder with contract.yaml and score.py")
    p.add_argument("--data", help="a provider-style table or folder to use instead of synthetic rows")
    p.add_argument("-n", type=int, default=300, help="synthetic rows (default 300)")
    p.add_argument("--seed", type=int, default=0)
    p.set_defaults(fn=cmd_check_task)
    p = sub.add_parser("contract", help="(operator) print a task's public contract")
    p.add_argument("task")
    p.set_defaults(fn=cmd_contract)

    # Agents
    p = sub.add_parser("submit", help="(agent) submit a bundle to the hub")
    p.add_argument("--hub", required=True)
    p.add_argument("--token")
    p.add_argument("--no-wait", dest="wait", action="store_false")
    p.add_argument("--partial-after", type=float, metavar="SECONDS",
                   help="stop waiting after this long and print the datasets that have reported "
                        "(a family submission waits for its slowest dataset otherwise)")
    p.add_argument("task")
    p.add_argument("bundle")
    p.set_defaults(fn=cmd_submit)
    p = sub.add_parser("synth", help="(agent) synthetic inputs from a public contract")
    p.add_argument("contract")
    p.add_argument("--out", default="synthetic_inputs")
    p.add_argument("-n", type=int, default=200)
    p.set_defaults(fn=cmd_synth)
    p = sub.add_parser("dryrun", help="(agent) run a bundle on synthetic inputs with full logs")
    p.add_argument("contract")
    p.add_argument("bundle")
    p.add_argument("-n", type=int, default=200)
    p.add_argument("--final", action="store_true",
                   help="use the final-evaluation limits (e.g. GPUs) instead of validation's")
    p.add_argument("--python", help="a Python with the sandbox image's packages (sandbox/requirements.lock); "
                                    f"default {DRYRUN_PYTHON} where it exists, else this one")
    p.set_defaults(fn=cmd_dryrun)

    from .confidential import add_parsers
    add_parsers(sub)

    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
