"""Approved-configuration lock.

`bmb-eval approve` records a fingerprint of everything that decides what
can leave the node: the node code, each task's contract and scorer, the
sandbox image and backend settings, and the private data files. While
the live fingerprint differs from approved.lock.json, the node refuses
to run submissions and alerts the operator: a difference in one task's own
files stops that task, any other difference stops them all (blocks()).
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .config import PKG, Config
from . import sandbox


config_lock = threading.RLock()  # held across lazy split promotion and its approval update
_hash_cache: dict[tuple, str] = {}
_seen: set[tuple] = set()          # keys used by the fingerprint being computed
HASH_CACHE = "hash_cache.json"     # in the node's state dir


def _cache_key(p: Path) -> tuple:
    st = p.stat()
    return str(p.resolve()), st.st_mtime_ns, st.st_size


def seed_hashes(hashes: dict[Path, str]) -> None:
    """Cache plaintext digests already verified during extraction, under their final paths."""
    for p, digest in hashes.items():
        try:
            key = _cache_key(p)
        except FileNotFoundError:
            continue
        _hash_cache[key] = digest


def _digest(p: Path) -> str:
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _file_hash(p: Path) -> str:
    key = _cache_key(p)
    _seen.add(key)
    if key not in _hash_cache:
        _hash_cache[key] = _digest(p)
    return _hash_cache[key]


def _load_hashes(state_dir: Path) -> None:
    """The per-file hashes of earlier processes, by (path, mtime, size) as in memory. Without
    them every start, `status`, `approve` and `connect` re-read every data file: 2 min 43 s of
    CPU on the public Modal node with 93 tasks (2026-11-03), all of it before a restarted node
    took any work."""
    try:
        for row in json.loads((state_dir / HASH_CACHE).read_text()):
            _hash_cache.setdefault((row[0], row[1], row[2]), row[3])
    except (OSError, ValueError, TypeError, IndexError):
        pass


def _save_hashes(state_dir: Path) -> None:
    """Keep the hashes of the files this fingerprint read (so the file stays bounded);
    written whole and renamed into place, as the node and a CLI command may both save."""
    rows = [[*k, _hash_cache[k]] for k in sorted(_seen) if k in _hash_cache]
    try:
        tmp = state_dir / f".{HASH_CACHE}.{os.getpid()}"
        tmp.write_text(json.dumps(rows))
        tmp.replace(state_dir / HASH_CACHE)
    except OSError:
        pass


def _dir_hash(d: Path, pattern: str = "*") -> str:
    h = hashlib.sha256()
    for p in sorted(d.rglob(pattern)):
        if p.is_file() and "__pycache__" not in p.parts:
            h.update(str(p.relative_to(d)).encode())
            h.update(p.read_bytes())
    return h.hexdigest()


def _tree_hash(d: Path) -> str:
    """Hash of a data folder: per-file hashes are cached by (path, mtime, size),
    so re-checking a large image folder costs one stat per file."""
    if not d.exists():
        return "missing"
    files = [(p, _cache_key(p)) for p in sorted(d.rglob("*")) if p.is_file()]
    uncached = [(p, k) for p, k in files if k not in _hash_cache]
    if len(uncached) > 1:
        with ThreadPoolExecutor(max_workers=min(16, max(1, os.cpu_count() or 4))) as pool:
            for (_, k), digest in zip(uncached, pool.map(_digest, (p for p, _ in uncached))):
                _hash_cache[k] = digest
    elif uncached:
        p, k = uncached[0]
        _hash_cache[k] = _digest(p)
    h = hashlib.sha256()
    for p, k in files:
        _seen.add(k)
        h.update(str(p.relative_to(d)).encode())
        h.update(_hash_cache[k].encode())
    return h.hexdigest()


def fingerprint_tasks(cfg: Config) -> dict:
    """Each task's contract, scorer and data hashes (also what a Modal node's MANIFEST records)."""
    tasks = {}
    for tid, t in sorted(cfg.tasks.items()):
        tasks[tid] = {
            "contract": _file_hash(t.dir / "contract.yaml"),
            "task_dir": _dir_hash(t.dir),  # scorer and anything it imports
            "inputs_dir": _tree_hash(t.inputs_dir) if t.inputs_dir else None,
            "answers_dir": _tree_hash(t.answers_dir) if t.answers_dir else None,
            "test_inputs_dir": _tree_hash(t.test_inputs_dir) if t.test_inputs_dir else None,
            "inputs": _file_hash(t.inputs) if t.inputs.exists() else "missing",
            "answers": _file_hash(t.answers) if t.answers.exists() else "missing",
        }
    return tasks


def fingerprint(cfg: Config, running: dict | None = None) -> dict:
    """`running`: the node-wide part (code, sandbox) of the process that asks, when that isn't
    what is on disk now (see blocks)."""
    _load_hashes(cfg.state_dir)
    _seen.clear()
    if running is not None:
        out = {**running, "tasks": _task_parts(cfg)}
        _save_hashes(cfg.state_dir)
        return out
    sb = {"backend": cfg.backend, "image_id": sandbox.make(cfg).image_id(), "runtime": cfg.runtime}
    if cfg.backend == "modal":
        sb["modal"] = {"environment": cfg.modal.environment, "app": cfg.modal.app}
    if cfg.batch_families:
        # A batched model sees several tasks' inputs at once: turning it on is approved like
        # any other change to what a model sees. Absent when off, so existing locks still match.
        sb["batch_families"] = True
    out = {
        "node_code": _dir_hash(PKG, "*.py"),
        "sandbox": sb,
        "tasks": _task_parts(cfg),
    }
    _save_hashes(cfg.state_dir)
    return out


def _task_parts(cfg: Config) -> dict:
    tasks = fingerprint_tasks(cfg)
    if cfg.backend == "modal":
        # And exactly what was uploaded to Modal for each task.
        from .modal_sync import local_manifest, task_digest
        manifest = local_manifest(cfg)
        for tid in tasks:
            tasks[tid]["uploaded"] = task_digest(manifest, tid)
    return tasks


def lock_path(cfg: Config) -> Path:
    return cfg.path.parent / "approved.lock.json"


def diff(cfg: Config) -> list[str]:
    """Return human-readable differences between live config and the lock."""
    everywhere, tasks = blocks(cfg)
    return everywhere + [d for t in sorted(tasks) for d in tasks[t]]


def blocks(cfg: Config, running: dict | None = None) -> tuple[list[str], dict[str, list[str]]]:
    """The same differences, split into those that concern every task (code, sandbox) and
    those in one task's own contract, scorer or data. One task's changed data used to stop
    all 152 tasks of a node (33 minutes on 2026-12-26).

    A Modal worker passes the code and sandbox it started with (`running`): those, not files
    since updated on disk, are what it runs, so an update being prepared doesn't stop it.
    Once the update is approved it no longer matches, and its replacement takes over."""
    with config_lock:
        p = lock_path(cfg)
        if not p.exists():
            return ["no approved.lock.json (run `bmb-eval approve`)"], {}
        approved = json.loads(p.read_text())
        live = fingerprint(cfg, running)

    def walk(a, b, prefix="") -> list[str]:
        out = []
        for k in sorted(set(a) | set(b)):
            av, bv = a.get(k), b.get(k)
            if isinstance(av, dict) and isinstance(bv, dict):
                out += walk(av, bv, f"{prefix}{k}.")
            elif av != bv:
                out.append(f"{prefix}{k}: approved={_short(av)} live={_short(bv)}")
        return out
    was, now = approved.pop("tasks", {}), live.pop("tasks")
    tasks = {t: d for t in sorted(set(was) | set(now))
             if (d := walk({t: was.get(t)}, {t: now.get(t)}, "tasks."))}
    return walk(approved, live), tasks


def _write_lock(path: Path, approved: dict) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(json.dumps(approved, indent=2) + "\n")
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def approve_test_split(cfg: Config, task: str) -> None:
    """Extend the existing approval to the newly authenticated test directory only."""
    with config_lock:
        path = lock_path(cfg)
        approved = json.loads(path.read_text())
        binding = approved["tasks"][task]
        if binding["test_inputs_dir"] != "missing":
            raise ValueError("test directory was already approved")
        binding["test_inputs_dir"] = _tree_hash(cfg.tasks[task].test_inputs_dir)
        _write_lock(path, approved)
        try:
            if diff(cfg):
                raise ValueError("sealed configuration changed during test unseal")
        except BaseException:
            binding["test_inputs_dir"] = "missing"
            _write_lock(path, approved)
            raise


def approve(cfg: Config) -> dict:
    with config_lock:
        fp = fingerprint(cfg)
        _write_lock(lock_path(cfg), fp)
        return fp


def _short(v):
    if isinstance(v, dict):
        return "(a task)"
    return v[:12] if isinstance(v, str) and len(v) == 64 else v
