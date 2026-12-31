"""Modal backend: each stage runs in its own Modal Sandbox (gVisor) on Modal's GPUs,
while the node loop (queue, quotas, audit log, approval lock) stays on the node's VM.

    stage sandbox   block_network=True, no secrets, gpu "H100:<n>", cpu/memory/timeout
                    from the contract; the trusted launcher (modal_entry) runs the
                    stage as uid 65534 with no capabilities and pid/file/memory limits
    data            Modal Volumes in the evaluation environment, mounted read-only,
                    one per task and kind, so a stage can be given exactly its own:
                      <p>-<task>-val / -test / -in    inputs the model sees, one per half
                      <p>-<task>-ans                  answers (score stage only)
                      <p>-<task>-task                 contract.yaml + score.py
                      <p>-sh-<sha16>                  one large shared file (the genome),
                                                      stored once, linked into inputs
                      <p>-bun-<digest>-<n>            one bundle's model files (predict only),
                                                      staged once and shared read-only by
                                                      every job of that bundle; deleted
                                                      BUNDLE_IDLE_S after its last job
                      <p>-blobs                       model files by sha256; only the trusted
                                                      stager mounts it
                      <p>-meta                        MANIFEST.json (what `modal-sync` uploaded)
    pipes           stdin is a file written into the sandbox; stdout is byte-capped in
                    the sandbox and read back after a size check (modal_entry)

Mount.host paths map to (volume, path) through state/modal/mounts.json, which
`bmb-eval modal-sync` writes (modal_sync.py). Each stage's mounts are checked
against an allowlist before anything starts: predict never gets answers, the
task folder, or the other half of the data. A batched predict (batch_families)
gets several of this node's tasks' inputs of one half, task i's at
/data/inputs/<i>; any other stage gets one task's.

A Modal failure (an API error, the sandbox gone without its launcher's report)
is retried here, and after that raised as SandboxLost: the node then hands the
job back to the hub without counting it. The model's own outcomes (exit codes,
timeouts, too much output, out of memory) are never retried.
"""
from __future__ import annotations

import hashlib
import itertools
import json
import os
import random
import re
import secrets
import threading
import time
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePosixPath

from . import audit
from .contract import Limits
from .sandbox import LOG_CAP, TORCH_ENV, Mount, Result, SandboxLost, SandboxRefused, _bytes

RUN = "/run/bmb"                  # launcher spec, stdin, stdout and stderr files in the sandbox
CONTRACT = "/contract.json"
INPUTS = "/data/inputs"
MOUNT_AT = {"bundle": "/bundle", "inputs": INPUTS + "/.vol", "inputs_validation": INPUTS + "/.vol",
            "inputs_test": INPUTS + "/.vol", "task": "/task", "answers": "/data/answers"}
SHARED_AT = INPUTS + "/.shared"
INPUT_KINDS = {"inputs", "inputs_validation", "inputs_test"}
# What each stage may mount. Anything else refuses the stage before it starts.
ALLOWED = {"predict": {"bundle", "contract"} | INPUT_KINDS,
           "validate": {"contract"} | INPUT_KINDS,
           "score": {"task", "answers"} | INPUT_KINDS}
COLD_START_S = 300               # sandbox timeout = stage timeout + this
WATCHDOG_GRACE_S = 120           # the launcher enforces the stage timeout; this is the backstop
OOM_CODE = 137                   # what Modal reports for a sandbox killed for memory
EXIT_POLLS = 20                  # polls (0.5 s apart) for a vanished sandbox's exit code
RETRY_BACKOFF_S = (2, 6, 18, 30)  # between attempts of a stage after a Modal failure
# Modal has no GPU (or container) free for this workspace: the stage waits for one, polling,
# rather than failing. Without the wait, a node allowed to run every queued job at once
# turned capacity refusals into hand-backs, half-hour pauses and, on a third, a counted
# infra_error (2026-10-31).
CAPACITY_WAIT_S = 6 * 3600
CAPACITY_POLL_S = (15, 30, 60, 120)
# A staged bundle outlives its last job by this long, so a family's next datasets (26
# genomic, 45 molprop, one bundle) and its final mount it as is. Staging it per job made
# 117 concurrent jobs list volumes until Modal refused ("VolumeListFiles rate limit
# exceeded", 2026-10-31).
BUNDLE_IDLE_S = 30 * 60
BLOB_WAIT_S = 2 * 3600           # wait for another job's upload; never take over a live batch
VISIBLE_POLL_S = (1, 2, 4, 8)    # between listings of a newly staged volume, jittered
# The longest a bundle's copy into its volume may take. Staging took at most 9.5 min (a
# 148 GB bundle) in 975 runs; a copy whose exit status Modal's client lost stalled the job
# for 16 h with no deadline (2026-11-04).
STAGE_TIMEOUT_S = 30 * 60


def _must_wait(e: Exception) -> bool:
    """Modal has no capacity free, or asks us to slow down: wait, don't fail the stage."""
    return "Insufficient capacity" in str(e) or "rate limit exceeded" in str(e)
MODAL_IMAGE_FILES = ("sandbox/modal/Dockerfile", "sandbox/modal/requirements.lock")


# Modal's errors for a request it will never accept (bad resources, credentials, access):
# not transient, so not retried, waited for or handed back.
PERMANENT_ERRORS = ("InvalidError", "ConflictError", "AuthError", "PermissionDeniedError",
                    "UnimplementedError")


def _permanent(e: BaseException | None) -> bool:
    while e is not None:
        if type(e).__name__ in PERMANENT_ERRORS:
            return True
        e = e.__cause__
    return False


class _Infra(Exception):
    """A failure of Modal, not of the model: retried."""


# ----------------------------------------------------------------- helpers

def _within(timeout_s: float, what: str, fn):
    """fn() in a thread of its own, waited for at most timeout_s. Modal's client can lose an
    exec and retry its exit status forever, long after the sandbox is gone."""
    box: dict = {}

    def run() -> None:
        try:
            box["value"] = fn()
        except BaseException as e:
            box["error"] = e
    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        raise TimeoutError(f"{what}: no answer from Modal after {timeout_s:.0f}s")
    if "error" in box:
        raise box["error"]
    return box.get("value")


def import_modal(settings=None):
    if settings is not None and settings.profile:
        os.environ.setdefault("MODAL_PROFILE", settings.profile)
    import modal
    return modal


def vol_name(prefix: str, *parts: str) -> str:
    """A valid Modal volume name (letters, digits, - _ .; under 64 characters)."""
    raw = "-".join([prefix, *parts])
    name = "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in raw)
    return name if len(name) <= 63 else name[:46] + "-" + hashlib.sha256(raw.encode()).hexdigest()[:16]


def modal_dir(cfg) -> Path:
    d = cfg.state_dir / "modal"
    d.mkdir(parents=True, exist_ok=True)
    return d


def image_record(cfg) -> dict:
    try:
        rec = json.loads((modal_dir(cfg) / "image.json").read_text())
        return rec if isinstance(rec, dict) else {}
    except (OSError, ValueError):
        return {}


def image_stamp(root: Path) -> str | None:
    """Digest of what goes into the Modal image: its Dockerfile and lock, and the package."""
    h = hashlib.sha256()
    for f in MODAL_IMAGE_FILES:
        if not (root / f).is_file():
            return None
        h.update(f.encode())
        h.update((root / f).read_bytes())
    pkg = root / "src" / "bmb_eval"
    for p in sorted(pkg.rglob("*.py")):
        if "__pycache__" not in p.parts:
            h.update(str(p.relative_to(root)).encode())
            h.update(p.read_bytes())
    return h.hexdigest()[:16]


def _repo_root() -> Path | None:
    return next((d for d in Path(__file__).resolve().parents
                 if (d / "sandbox" / "modal" / "Dockerfile").is_file()), None)


def stale_message(cfg, rec: dict | None = None) -> str | None:
    """Why this Modal node's image can't run its code, or None."""
    if rec is None:
        rec = image_record(cfg)
    if not rec.get("image_id"):
        return "the Modal sandbox image hasn't been built; run `bmb-eval modal-deploy`"
    root = _repo_root()
    want = image_stamp(root) if root else None
    if want and rec.get("stamp") != want:
        return (f"the Modal sandbox image ({rec.get('stamp')}) is older than this node's code ({want}); "
                "run `bmb-eval modal-deploy`, then `bmb-eval approve`")
    if rec.get("environment") != cfg.modal.environment:
        return (f"the Modal sandbox image was built in environment {rec.get('environment')!r}, "
                f"not {cfg.modal.environment!r}; run `bmb-eval modal-deploy`")
    if cfg.compiler_tasks:
        alt = rec.get("vep_image_id")
        if (rec.get("app") != cfg.modal.app or not want or
                not all(isinstance(i, str) and re.fullmatch(r"im-[a-zA-Z0-9_-]+", i)
                        for i in (rec["image_id"], alt)) or alt == rec["image_id"]):
            return "missing or invalid VEP image pair; run `bmb-eval modal-deploy`"
    elif "vep_image_id" in rec:
        return "unexpected VEP image; check modal.vep_compiler_tasks and run `bmb-eval modal-deploy`"
    return None


def checked_record(cfg) -> dict:
    """Validate the complete pair before approval, including before any automatic sync."""
    rec = image_record(cfg)
    if cfg.compiler_tasks or "vep_image_id" in rec:
        if problem := stale_message(cfg, rec):
            raise SystemExit(problem)
    return rec


def _context_filter(root: Path):
    """Image build context: only the image's own files and the package. The install
    directory also holds private data and the hub secret; none of it may go to Modal."""
    keep = [root / "sandbox" / "modal", root / "src" / "bmb_eval"]

    def ignore(p: Path) -> bool:
        p = p if p.is_absolute() else root / p
        if "__pycache__" in p.parts or p.suffix == ".pyc":
            return True
        return not any(p == k or k in p.parents or p in k.parents for k in keep)
    return ignore


def deploy(cfg, modal_mod=None, root: Path | None = None) -> dict:
    """Build the Modal image in the evaluation environment and record its id (it
    enters this node's approval fingerprint)."""
    m = modal_mod or import_modal(cfg.modal)
    root = root or _repo_root()
    if root is None:
        raise SystemExit("cannot find sandbox/modal/Dockerfile")
    stamp = image_stamp(root)
    if cfg.compiler_tasks and not stamp:
        raise SystemExit("cannot identify the VEP image source")
    s = cfg.modal
    app = m.App.lookup(s.app, create_if_missing=True, environment_name=s.environment)
    img = m.Image.from_dockerfile(root / "sandbox" / "modal" / "Dockerfile", context_dir=root,
                                  ignore=_context_filter(root))
    img = img.build(app) or img
    rec = {"image_id": img.object_id, "stamp": stamp, "environment": s.environment,
           "app": s.app, "built": time.time()}
    if cfg.compiler_tasks:
        # Inherit the *same* locked Python packages and Debian snapshot. Triton
        # builds a Python extension even when PyTorch's native JIT is disabled.
        if image_stamp(root) != stamp:
            raise SystemExit("the Modal source changed during the build")
        alt = img.run_commands(
            "apt-get -o Acquire::Check-Valid-Until=false update"
            " && apt-get install -y --no-install-recommends g++"
            " && rm -rf /var/lib/apt/lists/*",
            "printf '#include <Python.h>\\n' | cc -x c -I/usr/local/include/python3.12 -fsyntax-only -",
            "g++ --version",
        )
        rec["vep_image_id"] = (alt.build(app) or alt).object_id
        if img.object_id != rec["image_id"] or image_stamp(root) != stamp:
            raise SystemExit("the Modal base image changed during the VEP build")
        if problem := stale_message(cfg, rec):
            raise SystemExit(problem)
    # A failed second build must leave the complete previous release intact.
    dest = modal_dir(cfg) / "image.json"
    tmp = dest.with_suffix(f".{secrets.token_hex(8)}.tmp")
    tmp.write_text(json.dumps(rec, indent=2) + "\n")
    tmp.replace(dest)
    audit.record(cfg.state_dir, "modal_deploy", image_id=rec["image_id"], stamp=rec["stamp"],
                 environment=s.environment, vep_image_id=rec.get("vep_image_id"))
    return rec


# ----------------------------------------------------------------- planning

@dataclass
class Plan:
    entry: str
    volumes: dict = field(default_factory=dict)    # mount path in the sandbox -> volume name
    env: dict = field(default_factory=dict)        # BMB_* -> path in the sandbox (no root prefix)
    contract: Path | None = None
    bundle: Path | None = None
    mirror: list = field(default_factory=list)     # inputs folders the launcher assembles
    kinds: set = field(default_factory=set)
    task: str | None = None


@dataclass
class _Staged:
    """One bundle staged into a volume, which every job of that bundle mounts read-only."""
    volume: str
    ready: threading.Event = field(default_factory=threading.Event)   # staged, or failed
    error: str | None = None
    users: int = 0                                                    # stages holding it
    idle_since: float = 0.0


def load_mounts(cfg) -> list[dict]:
    try:
        return json.loads((modal_dir(cfg) / "mounts.json").read_text())["entries"]
    except (OSError, ValueError, KeyError):
        return []


def _lookup(entries: list[dict], host: Path) -> tuple[dict, str] | None:
    best = None
    for e in entries:
        k = Path(e["host"])
        if host == k or (e.get("is_dir") and k in host.parents):
            if best is None or len(str(k)) > len(best[0]["host"]):
                best = (e, "" if host == k else host.relative_to(k).as_posix())
    return best


def _join(*parts: str) -> str:
    return "/".join(p.strip("/") for p in parts if p and p.strip("/"))


# ------------------------------------------------------------------ sandbox

class ModalSandbox:
    def __init__(self, cfg, modal_mod=None):
        self.cfg = cfg
        self.s = cfg.modal
        self._m = modal_mod
        self._app = None
        self._image = None
        self._vep_image = None
        self._lock = threading.Lock()
        self._blobs_known: dict[str, int] = {}     # sha -> size, on the shared blobs volume
        self._uploading: dict[str, threading.Event] = {}   # sha -> its batch's completion
        self._blob_listings: dict[object, set[str]] = {}   # uploads overlapping each listing
        self._blobs_lock = threading.Lock()
        self._manifests: dict[Path, list[dict]] = {}   # bundle folder -> its files (use_manifest)
        self._staged: dict[str, _Staged] = {}      # bundle digest -> its staged volume
        self._staged_lock = threading.Lock()
        self._sweep_timer: threading.Timer | None = None
        # Called with a bundle's local folder once its files are staged on Modal: the node
        # lets go of its copy (the job may then wait hours for a GPU).
        self.on_staged = None
        # Each staging gets a volume name never used before, so a volume being deleted (idle,
        # or failed) is never the one a new staging writes, and two processes of one node
        # (the node, a selftest) never share one.
        self.instance = secrets.token_hex(3)       # names this process's sandboxes and volumes
        self._volume_names = (f"{self.instance}{n}" for n in itertools.count())

    # Modal handles, made on first use (the node can start, and be approved, offline).
    @property
    def m(self):
        if self._m is None:
            self._m = import_modal(self.s)
        return self._m

    def app(self):
        with self._lock:
            if self._app is None:
                self._app = self.m.App.lookup(self.s.app, create_if_missing=True,
                                              environment_name=self.s.environment)
            return self._app

    def image(self, *, vep: bool = False):
        with self._lock:
            if self._image is None:
                # The opt-in pair must never be picked up lazily from disk.
                if self.cfg.compiler_tasks:
                    raise SandboxRefused("VEP image pair isn't pinned")
                rec = image_record(self.cfg)
                if not rec.get("image_id"):
                    raise RuntimeError("no Modal image; run `bmb-eval modal-deploy`")
                self._load_images(rec)
            if vep:
                if self._vep_image is None:
                    raise SandboxRefused("VEP prediction image isn't pinned")
                return self._vep_image
            return self._image

    def volume(self, name: str, create: bool = False):
        return self.m.Volume.from_name(name, environment_name=self.s.environment, create_if_missing=create)

    def tags(self) -> dict:
        return {"bmb-eval": "1", "node": str(self.cfg.hub.get("node_id") or self.cfg.node_name)}

    def _load_images(self, rec: dict) -> None:
        base = self.m.Image.from_id(rec["image_id"])
        alt = self.m.Image.from_id(rec["vep_image_id"]) if self.cfg.compiler_tasks else None
        self._image, self._vep_image = base, alt

    def pin_image(self, rec: dict) -> None:
        """Pin exactly the snapshot checked against the approval lock, never a later write."""
        with self._lock:
            self._load_images(rec)

    # ------------------------------------------------------------- interface

    def image_id(self) -> str:
        return image_record(self.cfg).get("image_id") or "missing"

    def gpus_available(self) -> list[int]:
        """GPUs one job can have (memory, GB, each): a Modal container's maximum."""
        return [self.s.gpu_memory_gb] * self.s.max_gpus_per_job

    def kill_all(self, live: set[str] = frozenset()) -> int:
        """Stop every sandbox of this node, but not those of its workers in `live`."""
        def ids(tags: dict) -> dict:
            return {sb.object_id: sb for sb in self.m.Sandbox.list(app_id=self.app().app_id, tags=tags)}
        keep = {i for w in live for i in ids({**self.tags(), "instance": w})}
        n = 0
        for i, sb in ids(self.tags()).items():
            if i in keep:
                continue
            try:
                sb.terminate()
                n += 1
            except Exception:
                pass
        return n

    def _prediction_entries(self, entries: list[dict], predict_for: tuple[str, str] | None) -> list[dict]:
        """The trusted task and split select the image, never a bundle name or a stale mount."""
        if not predict_for or predict_for[0] not in self.cfg.tasks or predict_for[1] not in ("validation", "test"):
            raise SandboxRefused("prediction has no approved task and split")
        tid, split = predict_for
        mine = [e for e in entries if e["task"] == tid]
        if tid not in self.cfg.compiler_tasks:
            return mine
        # Reuse the upload planner to check the exact half, volume, path and
        # shared-file bindings, even when two tasks share a local directory.
        from . import modal_sync
        t = self.cfg.tasks[tid]
        kind = "inputs_test" if split == "test" else ("inputs_validation" if t.test_inputs_dir else "inputs")
        _, expected, _ = modal_sync.plan(replace(self.cfg, tasks={tid: t}))
        bound = [e for e in mine if e["kind"] == kind]
        if len(bound) != 1 or bound != [e for e in expected if e["kind"] == kind]:
            raise SandboxRefused("VEP prediction doesn't match the approved input binding")
        return bound

    def plan(self, entry: str, mounts: list[Mount], batched: bool = False, *,
             predict_for: tuple[str, str] | None = None) -> Plan:
        """Where each mount comes from, checked against the stage's allowlist."""
        p = Plan(entry)
        entries = load_mounts(self.cfg)
        if entry == "predict" and self.cfg.compiler_tasks and not batched:
            entries = self._prediction_entries(entries, predict_for)
        bundle_roots = [self.cfg.blob_dir.parent / "bundles", self.cfg.state_dir / "runs"]
        tasks = set()
        indexed = set()                          # batched inputs: task index -> task
        for mt in mounts:
            host = mt.host.resolve()
            if mt.env == "BMB_CONTRACT_FILE":
                p.kinds.add("contract")
                p.contract = host
                p.env[mt.env] = CONTRACT
                continue
            if mt.env == "BMB_BUNDLE" and any(r.resolve() in host.parents for r in bundle_roots):
                p.kinds.add("bundle")
                p.bundle = host
                p.env[mt.env] = MOUNT_AT["bundle"]
                continue
            hit = _lookup(entries, host)
            if hit is None:
                raise PermissionError(f"{entry}: {mt.env} is not on a synced volume (run `bmb-eval modal-sync`)")
            e, rel = hit
            p.kinds.add(e["kind"])
            tasks.add(e["task"])
            # A batched predict's inputs are numbered (BMB_INPUTS_DIR_<i>), each task's folder its own.
            idx = re.fullmatch(r"BMB_INPUTS(?:_DIR)?_(\d+)", mt.env)
            if bool(idx) != (batched and e["kind"] in INPUT_KINDS):
                raise PermissionError(f"{entry}: {mt.env} on a {'batched' if batched else 'single'} stage")
            at = f"{INPUTS}/{int(idx.group(1))}" if idx else INPUTS
            if idx:
                indexed.add((int(idx.group(1)), e["task"]))
            base = at + "/.vol" if e["kind"] in INPUT_KINDS else MOUNT_AT[e["kind"]]
            if p.volumes.setdefault(base, e["volume"]) != e["volume"]:
                raise PermissionError(f"{entry}: two volumes at {base}")
            path = _join(e.get("path", ""), rel)
            if e["kind"] in INPUT_KINDS and entry == "predict" and e.get("links"):
                for sha in sorted(set(e["links"].values())):
                    p.volumes[f"{SHARED_AT}/{sha[:16]}"] = vol_name(self.s.volume_prefix, "sh", sha[:16])
                if not path:                         # the inputs folder itself: mirrored
                    p.mirror.append(at)
                    p.env[mt.env] = at
                    continue
            p.env[mt.env] = "/" + _join(base, path)
        extra = p.kinds - ALLOWED.get(entry, set())
        if extra:
            raise PermissionError(f"{entry} may not mount {sorted(extra)}")
        halves = p.kinds & INPUT_KINDS
        if batched:
            # Only on a node that opted in, only its own tasks, one task per index, and one
            # half: the validation inputs of a task without a split are "inputs".
            if entry != "predict" or not self.cfg.batch_families:
                raise PermissionError(f"{entry}: batched, on a node that doesn't batch families")
            if not tasks <= set(self.cfg.tasks) or len(indexed) != len(tasks) or len(
                    {i for i, _ in indexed}) != len(tasks):
                raise PermissionError(f"{entry}: a batch mounts each of this node's tasks once")
            if "inputs_test" in halves and len(halves) > 1:
                raise PermissionError(f"{entry}: a batch mounts one half of the data")
        elif len(halves) > 1 or len(tasks) > 1:
            raise PermissionError(f"{entry} mounts more than one task's or half's data")
        if batched and tasks & self.cfg.compiler_tasks:
            raise PermissionError("VEP compiler predictions must run separately")
        if entry == "predict" and "bundle" not in p.kinds:
            raise PermissionError("predict has no bundle")
        p.task = next(iter(tasks), None) if len(tasks) == 1 else None
        if predict_for is not None and p.task != predict_for[0]:
            raise SandboxRefused("prediction task doesn't match the approved input binding")
        return p

    def run(self, *, name: str, entry: str, mounts: list[Mount], env: dict[str, str],
            limits: Limits, timeout_s: int, stdout_cap: int, stdin: bytes = b"",
            gpus: int = 0, predict_for: tuple[str, str] | None = None) -> Result:
        plan = self.plan(entry, mounts, batched="BMB_BATCH" in env, predict_for=predict_for)
        if gpus > self.s.max_gpus_per_job:
            raise PermissionError(f"{gpus} GPUs is more than one Modal container has")
        self.request(entry, limits, gpus)        # SandboxRefused before anything starts
        t0 = time.time()
        held = None                              # (digest, _Staged) of the bundle this stage mounts
        errors = []
        attempt = waits = 0
        try:
            while True:
                try:
                    if plan.bundle is not None and held is None:
                        held = self._hold_bundle(plan.bundle, name)
                        if self.on_staged is not None:
                            try:
                                self.on_staged(plan.bundle)
                            except Exception as e:
                                audit.record(self.cfg.state_dir, "worker_error", stage=name,
                                             error=f"on_staged: {type(e).__name__}")
                    r = self._attempt(plan, held and held[1].volume, entry, env, limits, timeout_s,
                                      stdout_cap, stdin, gpus)
                    if waits:
                        audit.record(self.cfg.state_dir, "modal_capacity_ready", stage=name,
                                     waited_s=round(time.time() - t0))
                    r.seconds = round(time.time() - t0, 2)
                    return r
                except (PermissionError, SandboxRefused):
                    raise
                except Exception as e:       # Modal's errors, connection failures, a lost sandbox
                    if _permanent(e):
                        audit.record(self.cfg.state_dir, "modal_request_refused", stage=name,
                                     error=f"{type(e).__name__}: {str(e)[:200]}")
                        raise SandboxRefused(f"{name}: {type(e).__name__}: {str(e)[:300]}") from e
                    if _must_wait(e) and time.time() - t0 < CAPACITY_WAIT_S:
                        if not waits:
                            audit.record(self.cfg.state_dir, "modal_capacity_wait", stage=name, gpus=gpus,
                                         reason=str(e)[:120])
                        # Jittered, so jobs refused together don't all ask again together.
                        time.sleep(CAPACITY_POLL_S[min(waits, len(CAPACITY_POLL_S) - 1)]
                                   * (0.5 + random.random()))
                        waits += 1
                        continue
                    errors.append(f"{type(e).__name__}: {str(e)[:200]}")
                    audit.record(self.cfg.state_dir, "modal_infra_failure", stage=name, attempt=attempt + 1,
                                 error=type(e).__name__)
                    if attempt >= self.s.retries:
                        raise SandboxLost(f"{name}: " + " | ".join(errors))
                    time.sleep(RETRY_BACKOFF_S[min(attempt, len(RETRY_BACKOFF_S) - 1)])
                    attempt += 1
        finally:
            if held is not None:
                self._release_bundle(*held)

    # -------------------------------------------------------------- one try

    def _attempt(self, plan: Plan, bundle_vol: str | None, entry: str, env: dict, limits: Limits,
                 timeout_s: int, stdout_cap: int, stdin: bytes, gpus: int) -> Result:
        vols = {path: self.volume(v).read_only() for path, v in plan.volumes.items()}
        if bundle_vol is not None:
            vols[MOUNT_AT["bundle"]] = self.volume(bundle_vol).read_only()
        cpus, mem_mib, mem_bytes = self.request(entry, limits, gpus)
        sb_timeout = timeout_s + COLD_START_S
        image = self.image(vep=entry == "predict" and plan.task in self.cfg.compiler_tasks)
        try:
            sb = self.m.Sandbox.create(
                "sleep", str(sb_timeout + 60), app=self.app(), image=image, volumes=vols,
                gpu=f"{self.s.gpu}:{gpus}" if gpus else None,
                cpu=(cpus, cpus), memory=(mem_mib, mem_mib),
                timeout=sb_timeout, block_network=True, tags={**self.tags(), "instance": self.instance})
        except Exception as e:
            raise _Infra(f"create: {type(e).__name__}: {e}") from e
        stopped = threading.Event()          # set when the backstop watchdog terminated it

        def stop() -> None:
            stopped.set()
            try:
                sb.terminate()
            except Exception:
                pass

        watchdog = threading.Timer(timeout_s + WATCHDOG_GRACE_S + 60, stop)
        try:
            root = getattr(sb, "fake_root", "")       # tests' FakeModal runs sandboxes in a folder
            fs = sb.filesystem
            fs.make_directory(root + RUN)
            if plan.contract is not None:
                fs.write_bytes(plan.contract.read_bytes(), root + CONTRACT)
            if stdin:
                fs.write_bytes(stdin, root + RUN + "/in.bin")
            threads = str(max(1, int(cpus)))
            spec = {
                "entry": entry, "run_dir": root + RUN, "timeout_s": timeout_s, "stdout_cap": stdout_cap,
                "memory_bytes": mem_bytes, "cpus": cpus, "pids": limits.pids,
                "gpus": gpus, "stdin": bool(stdin), "cwd": root + "/tmp" if root else "/tmp",
                "env": {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": root + "/tmp" if root else "/tmp",
                        "TMPDIR": root + "/tmp" if root else "/tmp", "PYTHONHASHSEED": "0",
                        "PYTHONDONTWRITEBYTECODE": "1", "PIP_NO_INDEX": "1", "HF_HUB_OFFLINE": "1",
                        "TRANSFORMERS_OFFLINE": "1", **TORCH_ENV,
                        **{v: threads for v in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")},
                        **{k: root + v for k, v in plan.env.items()}, **env},
                "mirror": [{"src": root + at + "/.vol", "dst": root + at, "shared": root + SHARED_AT}
                           for at in plan.mirror],
            }
            fs.write_bytes(json.dumps(spec).encode(), root + RUN + "/spec.json")
            watchdog.start()
            proc = sb.exec("python", "-m", "bmb_eval.modal_entry", root + RUN + "/spec.json", text=False)
            out = proc.stdout.read()
            proc.wait()
            status = json.loads(out.decode().strip().splitlines()[-1])
        except Exception as e:
            if stopped.is_set():             # the launcher never reported within the time limit
                return Result(-9, True, b"", False, "", 0.0)
            code = self._exit_code(sb)
            if code == OOM_CODE:             # Modal killed the sandbox for memory: the model's doing
                return Result(OOM_CODE, False, b"", False, "sandbox killed for memory", 0.0)
            raise _Infra(f"{type(e).__name__}: {e}; sandbox exit {code}") from e
        finally:
            watchdog.cancel()
        try:
            err = b""
            try:
                err = fs.read_bytes(root + RUN + "/err.log")[-LOG_CAP:]
            except Exception:
                pass
            data, overflow = b"", bool(status["overflow"])
            if not overflow:
                size = fs.stat(root + RUN + "/out.bin").size
                if size > stdout_cap:
                    overflow = True
                elif size:
                    data = fs.read_bytes(root + RUN + "/out.bin")
                    if len(data) != size:
                        raise _Infra(f"read {len(data)} of {size} output bytes")
            return Result(exit_code=int(status["exit_code"]), timed_out=bool(status["timed_out"]),
                          stdout=data, stdout_overflow=overflow,
                          stderr=err.decode(errors="replace"), seconds=0.0)
        except _Infra:
            raise
        except Exception as e:
            raise _Infra(f"reading results: {type(e).__name__}: {e}") from e
        finally:
            try:
                sb.terminate()
            except Exception:
                pass

    def request(self, entry: str, limits: Limits, gpus: int) -> tuple[float, int, int]:
        """(cpus, container memory MiB, the launcher's memory limit in bytes) for a stage.

        Validate and score get the contract's limits too, though they run no model and no
        GPU; on a CPU-only sandbox Modal accepts at most cpu_max_memory_mib and max_cpus, so
        they are clamped (a final's 1024g made every genomic final's validate fail,
        2026-10-31). Predict gets exactly the contract's limits, or SandboxRefused when
        Modal can't give them, before anything starts."""
        s = self.s
        want_mib = (_bytes(limits.memory) >> 20) + s.memory_headroom_mb
        cpus = float(limits.cpus)
        cap_mib = None if gpus else s.cpu_max_memory_mib
        if entry == "predict":
            if cpus > s.max_cpus or (cap_mib is not None and want_mib > cap_mib):
                raise SandboxRefused(
                    f"predict asks for {limits.cpus} CPUs and {limits.memory} memory"
                    + (f" with {gpus} GPU(s)" if gpus else " on a CPU-only sandbox")
                    + f"; Modal gives at most {s.max_cpus:g} CPUs"
                    + (f" and {cap_mib} MiB" if cap_mib is not None else ""))
            return cpus, want_mib, _bytes(limits.memory)
        cpus = min(cpus, s.max_cpus)
        mem_mib = min(want_mib, cap_mib) if cap_mib is not None else want_mib
        return cpus, mem_mib, min(_bytes(limits.memory), (mem_mib - s.memory_headroom_mb) << 20)

    def _exit_code(self, sb) -> int | None:
        """The sandbox's own exit code once it has gone (OOM shows as 137)."""
        for _ in range(EXIT_POLLS):
            try:
                code = sb.poll()
            except Exception:
                return None
            if code is not None:
                return code
            time.sleep(0.5)
        return None

    # -------------------------------------------------------------- bundles

    def learn_blobs(self, check: set[str] | None = None) -> None:
        """Learn which files Modal has; also check for missing files of a pending bundle."""
        vol = self.volume(vol_name(self.s.volume_prefix, "blobs"), create=True)
        # A listing may finish *after* an overlapping repair failed. Its stale snapshot
        # must not reinstate that file, even though the upload is no longer in progress.
        token = object()
        with self._blobs_lock:
            changed = self._blob_listings[token] = set(self._uploading)
        try:
            have = {e.path.strip("/"): e.size for e in vol.listdir("/")}
            with self._blobs_lock:
                for sha in changed:
                    have.pop(sha, None)
                for sha in check or ():
                    if sha not in have and sha not in changed:
                        self._blobs_known.pop(sha, None)
                self._blobs_known.update(have)
        finally:
            with self._blobs_lock:
                del self._blob_listings[token]

    def has_blob(self, sha: str, size: int) -> bool:
        """Whether Modal holds this model file, so this machine needn't download it. Every
        file there was hash-checked on this machine before it was uploaded."""
        with self._blobs_lock:
            return self._blobs_known.get(sha) == size

    def use_manifest(self, bundle: Path, files: list[dict], cache) -> None:
        """Run the bundle named by this folder from its (checked) manifest: files Modal has
        are used there, the others uploaded from `cache`. Nothing need be in the folder."""
        entries = []
        for f in files:
            e = {"path": PurePosixPath(f["path"]).as_posix(), "sha256": f["sha256"], "size": f["size"],
                 "local": str(cache.path(f["sha256"]))}
            if f.get("executable"):
                e["executable"] = True
            entries.append(e)
        self._manifests[bundle.resolve()] = sorted(entries, key=lambda e: e["path"])

    def drop_manifest(self, bundle: Path) -> None:
        self._manifests.pop(bundle.resolve(), None)

    def _bundle_files(self, bundle: Path) -> list[dict]:
        """The bundle's files with their sha256: from its manifest (use_manifest), or, for a
        folder without one (self-test, `bmb-eval eval`), by hashing what is in it."""
        if (files := self._manifests.get(bundle.resolve())) is not None:
            return files
        from .blobs import file_sha256
        files = []
        for f in sorted(bundle.rglob("*")):
            if f.is_symlink() or not f.is_file():
                continue
            st = f.stat()
            e = {"path": f.relative_to(bundle).as_posix(), "sha256": file_sha256(f), "size": st.st_size, "local": str(f)}
            if st.st_mode & 0o111:
                e["executable"] = True
            files.append(e)
        return files

    def _upload_blobs(self, files: list[dict], only: set[str] | None = None) -> None:
        need = {f["sha256"]: f for f in files if not only or f["sha256"] in only}
        # The volume is listed only when this bundle has a file not already known to be there:
        # the 26 datasets of a family share one bundle, and each listing pages through every blob.
        if not only:
            with self._blobs_lock:
                refresh = any(sha not in self._uploading and self._blobs_known.get(sha) != f["size"]
                              for sha, f in need.items())
            if refresh:
                self.learn_blobs(set(need))
        wait_deadline = None
        while need:
            # Recheck after listing: another bundle may have committed the same weights
            # meanwhile. Claim a batch together, and finish our own uploads before waiting
            # on anyone else. Neither the network nor another batch holds up the lock.
            done = threading.Event()
            with self._blobs_lock:
                if not only:
                    need = {sha: f for sha, f in need.items() if self._blobs_known.get(sha) != f["size"]}
                waiting = {self._uploading[sha] for sha in need if sha in self._uploading}
                todo = {sha: f for sha, f in need.items() if sha not in self._uploading}
                for changed in self._blob_listings.values():
                    changed.update(todo)
                for sha in todo:
                    self._blobs_known.pop(sha, None)   # including a stager's explicit repair
                    self._uploading[sha] = done
            if todo:
                committed = False
                try:
                    self._put_blobs(todo)
                    committed = True
                finally:
                    with self._blobs_lock:
                        for sha, f in todo.items():
                            del self._uploading[sha]
                            if committed:
                                self._blobs_known[sha] = f["size"]
                    done.set()
                audit.record(self.cfg.state_dir, "modal_blobs_uploaded", files=len(todo),
                             bytes=sum(f["size"] for f in todo.values()))
            if not waiting:
                return
            if wait_deadline is None:
                wait_deadline = time.monotonic() + BLOB_WAIT_S
            for ready in waiting:
                if not ready.wait(max(0, wait_deadline - time.monotonic())):
                    raise _Infra(f"another job's model upload did not finish within {BLOB_WAIT_S}s")
            # A failed upload leaves no cache entry. A waiter can supply its own copy.
            need = {sha: f for sha, f in need.items() if sha not in todo}
            only = None

    def _put_blobs(self, todo: dict[str, dict]) -> None:
        # Not downloaded because Modal had them, and gone from there since: this try fails, and
        # the job, handed back to the hub, comes again with links to download them.
        gone = [sha for sha, f in todo.items() if not Path(f["local"]).is_file()]
        if gone:
            raise _Infra(f"{len(gone)} model file(s) are no longer on Modal and not on this machine")
        vol = self.volume(vol_name(self.s.volume_prefix, "blobs"), create=True)
        with vol.batch_upload(force=True) as up:
            for sha, f in todo.items():
                up.put_file(f["local"], "/" + sha)

    def _hold_bundle(self, bundle: Path, name: str) -> tuple[str, _Staged]:
        """The volume holding this bundle's files, staged by the first job of the bundle;
        later jobs wait for it, then share it. Held until _release_bundle."""
        files = self._bundle_files(bundle)
        manifest = [{k: f[k] for k in ("path", "sha256", "size", "executable") if k in f} for f in files]
        digest = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
        with self._staged_lock:
            st = self._staged.get(digest)
            mine = st is None
            if mine:
                st = self._staged[digest] = _Staged(
                    vol_name(self.s.volume_prefix, "bun", digest[:16], next(self._volume_names)))
            st.users += 1
        try:
            if mine:
                try:
                    t0 = time.time()
                    self._stage_bundle(files, manifest, st.volume)
                    audit.record(self.cfg.state_dir, "modal_bundle_staged", stage=name, volume=st.volume,
                                 files=len(files), bytes=sum(f["size"] for f in files),
                                 seconds=round(time.time() - t0, 1))
                except Exception as e:
                    # Out of the registry before anyone is woken: a half-staged volume is never
                    # handed out, and the next job of this bundle stages it afresh.
                    st.error = f"{type(e).__name__}: {e}"
                    with self._staged_lock:
                        if self._staged.get(digest) is st:
                            del self._staged[digest]
                    self._delete_volume(st.volume)
                    raise
                finally:
                    st.ready.set()
            else:
                st.ready.wait()
                if st.error is not None:
                    raise _Infra(f"staging the bundle failed in another job: {st.error}")
        except BaseException:
            self._release_bundle(digest, st)
            raise
        return digest, st

    def _release_bundle(self, digest: str, st: _Staged) -> None:
        with self._staged_lock:
            st.users -= 1
            if not st.users:
                st.idle_since = time.time()
        self._sweep()

    def _sweep(self) -> None:
        """Delete staged volumes no job has held for BUNDLE_IDLE_S; check again when the
        next one comes due."""
        now = time.time()
        with self._staged_lock:
            self._sweep_timer = None
            idle = [d for d, s in self._staged.items() if not s.users and now - s.idle_since >= BUNDLE_IDLE_S]
            gone = [self._staged.pop(d).volume for d in idle]
            due = [s.idle_since + BUNDLE_IDLE_S for s in self._staged.values() if not s.users]
            if due:
                self._sweep_timer = threading.Timer(max(1.0, min(due) - now), self._sweep)
                self._sweep_timer.daemon = True
                self._sweep_timer.start()
        for v in gone:
            self._delete_volume(v)

    def _stage_bundle(self, files: list[dict], manifest: list[dict], vol: str) -> None:
        """Copy a bundle's files into its volume, in a trusted sandbox, and wait until
        they are all visible."""
        self._upload_blobs(files)
        self.volume(vol, create=True).hydrate()
        for attempt in range(2):
            sb = self.m.Sandbox.create(
                "sleep", "7200", app=self.app(), image=self.image(),
                volumes={"/blobs": self.volume(vol_name(self.s.volume_prefix, "blobs")).read_only(),
                         "/out": self.volume(vol)},
                cpu=(4.0, 8.0), memory=(4096, 8192), timeout=7200, block_network=True,
                tags={**self.tags(), "instance": self.instance})
            try:
                root = getattr(sb, "fake_root", "")
                sb.filesystem.make_directory(root + RUN)
                sb.filesystem.write_bytes(json.dumps({"blobs": root + "/blobs", "out": root + "/out",
                                                      "files": manifest}).encode(), root + RUN + "/stage.json")
                proc = sb.exec("python", "-m", "bmb_eval.modal_stage", root + RUN + "/stage.json", text=False)
                out, code = _within(STAGE_TIMEOUT_S, "staging the bundle",
                                    lambda: (proc.stdout.read(), proc.wait()))
                status = json.loads(out.decode().strip().splitlines()[-1]) if out.strip() else {}
            finally:
                try:
                    sb.terminate()
                    # Its volume writes are committed on exit.
                    _within(WATCHDOG_GRACE_S, "stopping the staging sandbox",
                            lambda: sb.wait(raise_on_termination=False))
                except Exception:
                    pass
            if status.get("ok"):
                self._wait_visible(vol, manifest)
                return
            if status.get("missing") and attempt == 0:
                self._upload_blobs(files, only=set(status["missing"]))
                continue
            raise RuntimeError(f"staging failed (exit {code}): {status}")
        raise RuntimeError("staging failed")

    def _wait_visible(self, vol: str, manifest: list[dict], timeout_s: float = 120) -> None:
        """Wait until the volume shows every staged file. Seen live: a sandbox started
        right after the stager could find the volume still empty, which would charge the
        model for a missing predict.py. Polled with a growing, jittered interval, and a
        rate-limited listing is just another poll: these listings are the API that ran
        out (2026-10-31)."""
        want = {f["path"]: f["size"] for f in manifest}
        deadline = time.time() + timeout_s
        for n in itertools.count():
            try:
                have = {e.path.strip("/"): e.size for e in self.volume(vol).listdir("/", recursive=True)
                        if getattr(getattr(e, "type", None), "name", "FILE") == "FILE"}
                if all(have.get(p) == size for p, size in want.items()):
                    return
            except Exception as e:
                if "rate limit exceeded" not in str(e):
                    raise
            if time.time() > deadline:
                raise RuntimeError(f"staged files not visible on {vol} after {timeout_s:.0f}s")
            time.sleep(VISIBLE_POLL_S[min(n, len(VISIBLE_POLL_S) - 1)] * (0.5 + random.random()))

    def _delete_volume(self, name: str) -> None:
        try:
            self.m.Volume.objects.delete(name, environment_name=self.s.environment, allow_missing=True)
        except Exception as e:
            audit.record(self.cfg.state_dir, "modal_volume_delete_failed", volume=name, error=type(e).__name__)


def cleanup_jobs(cfg, modal_mod=None, live: set[str] = frozenset()) -> int:
    """Delete bundle volumes a previous run of the node left behind (at node start), not
    those of its workers in `live`."""
    sb = ModalSandbox(cfg, modal_mod)
    # By the whole name, not a prefix: a task called "bun" or "job" has volumes <p>-bun-val, ...
    ours = re.compile(re.escape(vol_name(cfg.modal.volume_prefix, "")) + r"bun-[0-9a-f]{16}-([0-9a-f]{6})\d+")
    n = 0
    for v in sb.m.Volume.objects.list(environment_name=cfg.modal.environment):
        name = getattr(v, "name", None) or ""
        if (mine := ours.fullmatch(name)) and mine.group(1) not in live:
            sb._delete_volume(name)
            n += 1
    return n
