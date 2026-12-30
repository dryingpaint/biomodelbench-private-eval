"""`bmb-eval modal-sync`: put a Modal node's prepared task data on Modal Volumes.

Run by connect and update (after the data check, before the self-test), or by
hand. For each task it uploads what changed into the task's volumes (see
modal_backend.py for the layout), then writes:

- state/modal/mounts.json: which host path is on which volume, for ModalSandbox;
- MANIFEST.json, locally and on the <prefix>-meta volume: each task's tree
  hashes, exactly as approval.fingerprint computes them, and every uploaded
  file's size and sha256 per volume.

The approval fingerprint holds each task's part of the manifest (task_digest), so
`bmb-eval approve` approves the data as uploaded, and the node stops taking a
task's jobs when its part on Modal differs from the approved one (drift()), or
when one of its volumes' files differ from the manifest (verify(), at start and
hourly).

Large files (SHARED_MIN_BYTES and up) that both halves of a task see (pass-
through files, such as the reference genome every genomic task links in) go
once into a volume of their own, <prefix>-sh-<sha16>, which only those tasks'
predict stages mount.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path

from . import approval, audit, modal_backend
from .modal_backend import modal_dir, vol_name

SHARED_MIN_BYTES = 256 << 20
MANIFEST = "MANIFEST.json"
LINKS = ".bmb_links.json"        # in an inputs volume: which of its files are shared ones
# Modal rate-limits its API (ResourceExhaustedError when ~100 volumes are listed at once).
LIST_TRIES = 6                  # attempts per call, with exponential back-off and jitter
LIST_BACKOFF_S = 1.0            # first back-off; doubles each time, capped at LIST_BACKOFF_MAX_S
LIST_BACKOFF_MAX_S = 30.0
LIST_CONCURRENCY = 4            # volumes listed at once
VERIFY_MAX_AGE_S = 3600         # a volume verified this recently (same files) isn't listed again
ALL = "*"                       # in drift() and verify(): a problem that concerns every task


class ModalCheckError(Exception):
    """Modal couldn't be asked (rate limit, API error, timeout): nothing is known about
    drift, either way. Never treated as drift."""


def _not_found(e: BaseException) -> bool:
    return type(e).__name__ in ("NotFoundError",)


def call_with_retry(fn, what: str, tries: int | None = None, stop=lambda: False):
    """fn() with exponential back-off and jitter on Modal's transient errors (rate limits,
    service errors, timeouts). A missing object is returned as the error itself
    (NotFoundError: real drift, not a transient). Raises ModalCheckError when tries run out,
    or without trying again once stop() is true."""
    import random
    import time
    tries = tries or LIST_TRIES
    last = None
    for attempt in range(tries):
        if stop():
            raise ModalCheckError(f"{what}: the node is stopping")
        try:
            return fn()
        except Exception as e:
            if _not_found(e):
                raise
            last = e
            if attempt + 1 < tries:
                delay = min(LIST_BACKOFF_MAX_S, LIST_BACKOFF_S * 2 ** attempt)
                until = time.time() + delay * (0.5 + random.random() / 2)
                while not stop() and (left := until - time.time()) > 0:
                    time.sleep(min(left, 0.5))
    raise ModalCheckError(f"{what}: {type(last).__name__}: {str(last)[:160]}") from last


def _listing(vol, name: str, stop=lambda: False) -> dict[str, int]:
    return call_with_retry(lambda: {e.path.strip("/"): e.size for e in vol.listdir("/", recursive=True)
                                    if _is_file(e)}, f"listing {name}", stop=stop)


def _is_file(entry) -> bool:
    """A volume listing entry that is a file (modal's FileEntryType is an IntEnum)."""
    return getattr(getattr(entry, "type", None), "name", "FILE") == "FILE"


def _files(src: Path) -> dict[str, Path]:
    """relative path -> file, for a folder or a single file."""
    if src.is_file():
        return {src.name: src}
    return {p.relative_to(src).as_posix(): p for p in sorted(src.rglob("*")) if p.is_file()}


def plan(cfg) -> tuple[dict, list[dict], dict]:
    """(volume -> {remote path: local file}, mount table entries, shared sha -> local file)."""
    pre = cfg.modal.volume_prefix
    vols: dict[str, dict[str, Path]] = {}
    entries: list[dict] = []
    shared: dict[str, Path] = {}
    for tid, t in sorted(cfg.tasks.items()):
        halves = []
        if t.inputs_dir:
            halves.append(("inputs_validation" if t.test_inputs_dir else "inputs",
                           "val" if t.test_inputs_dir else "in", t.inputs_dir))
        if t.test_inputs_dir:
            halves.append(("inputs_test", "test", t.test_inputs_dir))
        # Large files in every half of this task (or its only half) are stored once.
        seen: dict[str, list] = {}
        for kind, _, d in halves:
            for rel, f in _files(d).items():
                if f.stat().st_size >= SHARED_MIN_BYTES:
                    seen.setdefault(rel, []).append((kind, approval._file_hash(f), f))
        dedup = {rel: v[0][1] for rel, v in seen.items()
                 if len(v) == len(halves) and len({h for _, h, _ in v}) == 1}
        for rel, sha in dedup.items():
            shared[sha] = seen[rel][0][2]
        for kind, suffix, d in halves:
            name = vol_name(pre, tid, suffix)
            files = {rel: f for rel, f in _files(d).items() if rel not in dedup}
            vols[name] = files
            entries.append({"host": str(d.resolve()), "volume": name, "kind": kind, "task": tid,
                            "path": "", "is_dir": True, "links": dedup})
        if not t.inputs_dir:            # a bare samples table (no inputs folder)
            name = vol_name(pre, tid, "in")
            vols[name] = {"samples.parquet": t.inputs}
            entries.append({"host": str(t.inputs.resolve()), "volume": name, "kind": "inputs", "task": tid,
                            "path": "samples.parquet", "is_dir": False})
        ans = vol_name(pre, tid, "ans")
        vols[ans] = {"answers.parquet": t.answers}
        entries.append({"host": str(t.answers.resolve()), "volume": ans, "kind": "answers", "task": tid,
                        "path": "answers.parquet", "is_dir": False})
        if t.answers_dir:
            vols[ans].update({f"answers_files/{r}": f for r, f in _files(t.answers_dir).items()})
            entries.append({"host": str(t.answers_dir.resolve()), "volume": ans, "kind": "answers",
                            "task": tid, "path": "answers_files", "is_dir": True})
        task_vol = vol_name(pre, tid, "task")
        vols[task_vol] = {r: f for r, f in _files(t.dir).items() if "__pycache__" not in Path(r).parts}
        entries.append({"host": str(t.dir.resolve()), "volume": task_vol, "kind": "task", "task": tid,
                        "path": "", "is_dir": True})
    for sha, f in shared.items():
        vols[vol_name(pre, "sh", sha[:16])] = {"blob": f}
    return vols, entries, shared


def task_volumes(cfg, entries: list[dict], tid: str) -> list[str]:
    """Every volume a task's stages may mount: its own, and the large shared files'."""
    mine = [e for e in entries if e["task"] == tid]
    return sorted({e["volume"] for e in mine} | {vol_name(cfg.modal.volume_prefix, "sh", sha[:16])
                                                 for e in mine for sha in (e.get("links") or {}).values()})


def build_manifest(cfg, vols: dict, entries: list[dict]) -> dict:
    fp = approval.fingerprint_tasks(cfg)
    return {
        "environment": cfg.modal.environment,
        "tasks": {t: {"data": fp[t], "volumes": task_volumes(cfg, entries, t)} for t in fp},
        "volumes": {v: {rel: [f.stat().st_size, approval._file_hash(f)] for rel, f in sorted(files.items())}
                    for v, files in sorted(vols.items())},
    }


def manifest_bytes(m: dict) -> bytes:
    return (json.dumps(m, indent=1, sort_keys=True) + "\n").encode()


def local_manifest(cfg) -> dict:
    try:
        return json.loads((modal_dir(cfg) / MANIFEST).read_text())
    except (OSError, ValueError):
        return {}


def task_digest(manifest: dict, tid: str) -> str:
    """Hash of everything a manifest says about one task: its data's hashes and every file
    in every volume its stages mount."""
    try:
        t = manifest["tasks"][tid]
        part = {"data": t["data"], "volumes": {v: manifest["volumes"][v] for v in t["volumes"]}}
    except (KeyError, TypeError):
        return "missing"
    return hashlib.sha256(json.dumps(part, sort_keys=True).encode()).hexdigest()


def unsynced(cfg) -> list[str]:
    """Tasks whose data on this machine isn't what was last uploaded."""
    have = local_manifest(cfg).get("tasks") or {}
    return [t for t, fp in approval.fingerprint_tasks(cfg).items() if (have.get(t) or {}).get("data") != fp]


def sync(cfg, modal_mod=None, say=print, relist: bool = False) -> dict:
    """Upload what changed; write the mount table and the manifest (local and on Modal).

    Volumes whose files are the ones last uploaded aren't listed, unless `relist`: listing
    all 610 took over 6 minutes to send two small files (2026-12-26). The node's hourly
    check (verify) lists them, and forgets the upload record of one that differs."""
    from concurrent.futures import ThreadPoolExecutor
    m = modal_mod or modal_backend.import_modal(cfg.modal)
    env = cfg.modal.environment
    approval._load_hashes(cfg.state_dir)
    vols, entries, shared = plan(cfg)
    manifest = build_manifest(cfg, vols, entries)
    links = {e["volume"]: e["links"] for e in entries if e.get("links") is not None}
    uploaded = _uploaded(cfg)

    def record(name: str) -> dict:
        """What a volume holds, for uploaded.json: its files' hashes and its links."""
        rec = {rel: h for rel, (_, h) in manifest["volumes"][name].items()}
        if name in links:
            rec[LINKS] = hashlib.sha256(json.dumps(links[name], sort_keys=True).encode()).hexdigest()
        return rec
    todo = [n for n in sorted(vols) if relist or uploaded.get(n) != record(n)]

    def one(name: str) -> int:
        files, want, was = vols[name], manifest["volumes"][name], uploaded.get(name, {})
        vol = m.Volume.from_name(name, environment_name=env, create_if_missing=True)
        # A listing that fails (rate limit) must not look like an empty volume: that would
        # re-upload everything. Retried, then the sync stops with the error.
        have = _listing(vol, name)         # (through the handle that creates a new volume)
        # The size check catches most changes; a recorded hash catches same-size edits.
        send = {rel: f for rel, f in files.items()
                if have.get(rel) != want[rel][0] or was.get(rel) != want[rel][1]}
        if send:
            say(f"  {name}: uploading {len(send)} file(s), {sum(f.stat().st_size for f in send.values()) >> 20} MB")
            with vol.batch_upload(force=True) as up:
                for rel, f in send.items():
                    up.put_file(str(f), "/" + rel)
        if name in links:
            with vol.batch_upload(force=True) as up:
                up.put_file(io.BytesIO(json.dumps(links[name], sort_keys=True).encode()), "/" + LINKS)
        for rel in sorted(set(have) - set(want) - {LINKS}):
            vol.remove_file("/" + rel)
        return len(send)
    sent, error = 0, None
    with ThreadPoolExecutor(LIST_CONCURRENCY) as pool:
        for name, job in [(n, pool.submit(one, n)) for n in todo]:
            try:
                sent += job.result()
                _record_uploaded(cfg, name, record(name))
            except Exception as e:
                error = error or e       # the volumes that did finish stay recorded
    if error is not None:
        raise error
    body = manifest_bytes(manifest)
    meta = m.Volume.from_name(vol_name(cfg.modal.volume_prefix, "meta"), environment_name=env,
                              create_if_missing=True)
    with meta.batch_upload(force=True) as up:
        up.put_file(io.BytesIO(body), "/" + MANIFEST)
    _write(modal_dir(cfg) / MANIFEST, body.decode())
    _write(modal_dir(cfg) / "mounts.json", json.dumps({"entries": entries}, indent=1) + "\n")
    audit.record(cfg.state_dir, "modal_sync", volumes=len(vols), checked=len(todo), files_sent=sent,
                 shared=len(shared), manifest=hashlib.sha256(body).hexdigest())
    return manifest


def _write(path: Path, text: str) -> None:
    """Whole or not at all: the running node reads these files while a command writes them."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}")
    tmp.write_text(text)
    tmp.replace(path)


def _uploaded(cfg) -> dict:
    try:
        return json.loads((modal_dir(cfg) / "uploaded.json").read_text())
    except (OSError, ValueError):
        return {}


def _record_uploaded(cfg, volume: str, files: dict | None) -> None:
    """What a volume holds now; None when that isn't known any more."""
    rec = _uploaded(cfg)
    rec.pop(volume, None)
    if files is not None:
        rec[volume] = files
    _write(modal_dir(cfg) / "uploaded.json", json.dumps(rec))


def remote_manifest(cfg, modal_mod=None) -> bytes:
    m = modal_mod or modal_backend.import_modal(cfg.modal)
    meta = m.Volume.from_name(vol_name(cfg.modal.volume_prefix, "meta"), environment_name=cfg.modal.environment)
    return call_with_retry(lambda: b"".join(meta.read_file("/" + MANIFEST)), "reading the manifest")


def drift(cfg, modal_mod=None) -> dict[str, str]:
    """Why the data on Modal isn't what the operator approved, by task (ALL: every task);
    {} when it is. Raises ModalCheckError when Modal couldn't be asked."""
    try:
        approved = json.loads(approval.lock_path(cfg).read_text())
    except (OSError, ValueError):
        return {ALL: "no approved.lock.json"}
    try:
        manifest = json.loads(remote_manifest(cfg, modal_mod))
        tasks = manifest["tasks"]
    except ModalCheckError:
        raise
    except (ValueError, KeyError, TypeError):
        return {ALL: "the manifest on Modal is unreadable (run `bmb-eval modal-sync`)"}
    except Exception as e:
        if _not_found(e):
            return {ALL: "the manifest on Modal is missing (run `bmb-eval modal-sync`)"}
        raise ModalCheckError(f"reading the manifest: {type(e).__name__}") from e
    out = {}
    for tid, fp in (approved.get("tasks") or {}).items():
        data = {k: v for k, v in fp.items() if k != "uploaded"}
        if (tasks.get(tid) or {}).get("data") != data or task_digest(manifest, tid) != fp.get("uploaded"):
            out[tid] = "the data on Modal isn't the approved data (run `bmb-eval approve`)"
    return out


def _verify_cache_path(cfg) -> Path:
    return modal_dir(cfg) / "verified.json"


def verify(cfg, modal_mod=None, max_age_s: float | None = None, stop=lambda: False,
           pause_s: float = 0) -> dict[str, str]:
    """Each volume's files (paths and sizes) against the local manifest: catches a
    volume changed on Modal behind the manifest's back. The problems by task (ALL: every
    task), {} when every volume matches.

    Volumes are listed a few at a time, each call retried with back-off. A volume that
    matched within max_age_s (with these same files) isn't listed again, so a check cut
    short by rate limits, or by stop() turning true, resumes where it stopped. (Python
    waits for these threads before it exits: without stop, an idle node that had just
    started checking 610 volumes took 164 s to stop, 2026-12-27.) Each thread waits
    pause_s before each listing: 618 volumes at full speed used up Modal's listing rate, and
    models being staged were refused (2026-12-30). Raises ModalCheckError when some volume
    couldn't be listed and no listing showed a difference (real drift wins)."""
    import time
    from concurrent.futures import ThreadPoolExecutor
    m = modal_mod or modal_backend.import_modal(cfg.modal)
    manifest = local_manifest(cfg)
    if not manifest:
        return {ALL: "no local manifest (run `bmb-eval modal-sync`)"}
    max_age_s = VERIFY_MAX_AGE_S if max_age_s is None else max_age_s
    try:
        cache = json.loads(_verify_cache_path(cfg).read_text())["checked"]
    except (OSError, ValueError, KeyError, TypeError):
        cache = {}
    digest = {n: hashlib.sha256(json.dumps(f, sort_keys=True).encode()).hexdigest()
              for n, f in manifest["volumes"].items()}
    now = time.time()

    def fresh(name: str) -> bool:
        at, files = cache.get(name, (0, None))
        return files == digest[name] and now - at <= max_age_s
    todo = [(n, f) for n, f in sorted(manifest["volumes"].items()) if not fresh(n)]

    def check(item):
        name, files = item
        until = time.time() + pause_s
        while not stop() and (left := until - time.time()) > 0:
            time.sleep(min(left, 0.5))
        try:
            have = _listing(m.Volume.from_name(name, environment_name=cfg.modal.environment), name, stop)
        except ModalCheckError as e:
            return name, None, str(e)
        except Exception as e:
            if _not_found(e):
                return name, f"{name}: the volume is missing", None
            return name, None, f"{name}: {type(e).__name__}"
        have.pop(LINKS, None)
        want = {rel: v[0] for rel, v in files.items()}
        if have == want:
            return name, "", None
        extra, missing = sorted(set(have) - set(want)), sorted(set(want) - set(have))
        changed = sorted(r for r in set(have) & set(want) if have[r] != want[r])
        return name, f"{name}: {len(extra)} unexpected, {len(missing)} missing, {len(changed)} changed file(s)", None

    wrong, failed = {}, []
    with ThreadPoolExecutor(max_workers=LIST_CONCURRENCY) as pool:
        for name, problem, err in pool.map(check, todo):
            if err is not None:
                failed.append(err)
            elif problem:
                wrong[name] = problem
                cache.pop(name, None)
                _record_uploaded(cfg, name, None)      # the next sync looks at this volume again
            else:
                cache[name] = (time.time(), digest[name])
    _write(_verify_cache_path(cfg), json.dumps({"checked": {n: v for n, v in cache.items() if n in digest}}))
    if wrong:
        # The reason goes to the hub and into launch reports: without this node's name.
        wrong = {v: p.removeprefix(cfg.modal.volume_prefix + "-") for v, p in wrong.items()}
        return {tid: wrong[v] for tid, t in manifest["tasks"].items() for v in t["volumes"] if v in wrong}
    if failed:
        raise ModalCheckError(f"{len(failed)} of {len(todo)} volume(s) couldn't be listed (first: {failed[0]})")
    return {}
