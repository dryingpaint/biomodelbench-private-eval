"""Provider-side node configuration (config.yaml, never committed)."""
from __future__ import annotations

import os
import re
import shutil
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .contract import Contract

PKG = Path(__file__).resolve().parent  # the bmb_eval package directory
CACHE_GB = 300     # model-file cache when config.yaml doesn't say, on a disk of 600 GB or more
# A Modal sandbox lives at most 24 h; a batch's predict also needs its cold start and margin.
BATCH_MAX_PREDICT_S = 23 * 3600


def default_cache_gb(blob_dir: Path) -> int:
    """CACHE_GB, or half the disk holding the cache if that is less. A flat 300 GB on a
    290 GB disk never evicted anything: the disk filled first."""
    p = blob_dir
    while not p.exists() and p != p.parent:
        p = p.parent
    return max(1, min(CACHE_GB, (shutil.disk_usage(p).total >> 30) // 2))


def default_min_free_gb(blob_dir: Path) -> int:
    """Free disk the node keeps: it takes no job whose model files would leave less. 10% of
    the disk holding the cache, at least 20 GB."""
    p = blob_dir
    while not p.exists() and p != p.parent:
        p = p.parent
    return max(20, (shutil.disk_usage(p).total >> 30) // 10)


@dataclass
class TaskBinding:
    id: str
    dir: Path          # contract.yaml + score.py
    inputs: Path       # samples table the model sees (parquet)
    answers: Path      # private answers parquet (only the scorer sees this)
    contract: Contract
    inputs_dir: Path | None = None  # folder the model sees, holding inputs + its files
    answers_dir: Path | None = None  # scorer-only files (data.private)
    test_inputs_dir: Path | None = None  # held-out test half, when the contract has `split`

    @property
    def test_inputs(self) -> Path | None:
        return self.test_inputs_dir / "samples.parquet" if self.test_inputs_dir else None


@dataclass
class ModalSettings:
    """The `modal:` section of a Modal node's config.yaml (sandbox.backend: modal)."""
    environment: str = "bmb-eval"     # Modal environment holding the evaluation volumes and app
    app: str = "bmb-eval-sandbox"     # Modal app the sandboxes belong to
    profile: str | None = None        # ~/.modal.toml profile (MODAL_PROFILE), e.g. biomodelbench
    gpu: str = "H100"
    max_gpus: int = 64                # GPUs this node may hold at once, across all jobs
    max_jobs: int = 16                # evaluations at once
    max_gpus_per_job: int = 8         # what one Modal container can have
    gpu_memory_gb: int = 80
    volume_prefix: str = ""           # names this node's volumes; default: the node name
    retries: int = 2                  # retries of a stage after a Modal (not model) failure
    memory_headroom_mb: int = 2048    # container memory above the contract's, for the launcher
    # What Modal accepts per sandbox (InvalidError past them; measured 2026-11-01): 64 CPUs,
    # and 344064 MiB on a CPU-only sandbox. GPU sandboxes took up to 2,000,000 MiB (H100:8).
    max_cpus: float = 64
    cpu_max_memory_mib: int = 344064
    # Operator-supplied exact bindings, never a prefix, a family or a bundle flag.
    vep_compiler_tasks: list[str] = field(default_factory=list)

    @classmethod
    def parse(cls, raw: dict | None, node_name: str) -> "ModalSettings":
        known = {f for f in cls.__dataclass_fields__}
        raw = dict(raw or {})
        if bad := set(raw) - known:
            raise SystemExit(f"modal: unknown setting(s) {sorted(bad)}")
        s = cls(**raw)
        ids = s.vep_compiler_tasks
        if (not isinstance(ids, list) or len(ids) > 3
                or any(not isinstance(t, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", t) for t in ids)
                or len(set(ids)) != len(ids)):
            raise SystemExit("modal.vep_compiler_tasks must list at most three distinct exact task IDs")
        if not s.volume_prefix:
            s.volume_prefix = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in node_name)[:24]
        return s


@dataclass
class Config:
    path: Path
    node_name: str
    state_dir: Path
    backend: str
    image: str
    runtime: str | None
    allow_unisolated: bool
    webhook_url: str | None
    infra_failure_threshold: int
    retain_bundles: bool
    cache_gb: int      # model-file cache size before least-recently-used files go
    min_free_gb: int   # free disk kept: no job is taken whose model files would leave less
    # Evaluations run at once (each admitted only when its contract's CPUs, memory and GPUs
    # fit what is free). 1 (the default) runs them one at a time, as nodes always have.
    max_parallel: int
    hub: dict          # {url, node_id, secret} once connected; {} before
    blob_dir: Path | None = None   # model-file cache; default state_dir/blobs
    modal: ModalSettings | None = None   # sandbox.backend: modal
    # The systemd user unit the node runs as. A second node on the same machine (e.g. a
    # Modal node beside a container node) needs its own.
    service_name: str = "bmb-eval"
    # On SIGTERM (a restart) the node takes no new work and waits this long for the
    # evaluations it is running to finish before stopping anyway. GPU evaluations run up
    # to hours; the systemd unit's TimeoutStopSec is set from it (install-service).
    drain_timeout_s: int = 7200
    # Family batching (off by default; for our own public-data nodes, never a provider's):
    # jobs of one bundle and split on several of this node's tasks share one predict
    # sandbox, which loads the model once and so sees every batched task's inputs together
    # (docs/THREAT_MODEL.md). Validate and score stay per task.
    batch_families: bool = False
    batch_max_tasks: int = 32
    # The whole batch's predict time limit: the sum of its tasks' limits, at most this.
    # Tasks a batch cut off still run, each alone (Modal's sandboxes live at most 24 h).
    batch_max_predict_s: int = 6 * 3600
    tasks: dict[str, TaskBinding] = field(default_factory=dict)
    raw: dict = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path | str = "config.yaml") -> "Config":
        path = Path(path).resolve()
        if not path.exists():
            raise SystemExit(f"{path} not found. Run `bmb-eval init` first.")
        raw = yaml.safe_load(path.read_text()) or {}
        base = path.parent

        def rel(p: str) -> Path:
            q = Path(p).expanduser()
            return q if q.is_absolute() else (base / q).resolve()

        sb = raw.get("sandbox", {})
        al = raw.get("alerts", {})
        state_dir = rel(raw.get("state_dir", "state"))
        blob_dir = rel(raw["blob_dir"]) if raw.get("blob_dir") else state_dir / "blobs"
        cfg = cls(
            path=path,
            node_name=raw.get("node_name", "bmb-eval-node"),
            state_dir=state_dir,
            backend=sb.get("backend", "docker"),
            image=sb.get("image", "bmb-eval-sandbox:latest"),
            runtime=sb.get("runtime"),
            allow_unisolated=bool(sb.get("i_understand_local_backend_is_not_isolated", False)),
            webhook_url=al.get("webhook_url"),
            infra_failure_threshold=int(al.get("infra_failure_threshold", 3)),
            retain_bundles=bool(raw.get("retain_bundles", False)),
            cache_gb=int(raw["cache_gb"]) if raw.get("cache_gb") is not None else default_cache_gb(blob_dir),
            min_free_gb=(int(raw["min_free_gb"]) if raw.get("min_free_gb") is not None
                         else default_min_free_gb(blob_dir)),
            max_parallel=max(1, int(raw.get("max_parallel", 1))),
            hub=dict(raw.get("hub") or {}),
            blob_dir=blob_dir,
            service_name=str(raw.get("service_name") or "bmb-eval"),
            drain_timeout_s=max(0, int(raw.get("drain_timeout_s", 7200))),
            batch_families=bool(raw.get("batch_families", False)),
            batch_max_tasks=max(2, int(raw.get("batch_max_tasks", 32))),
            batch_max_predict_s=min(BATCH_MAX_PREDICT_S, max(60, int(raw.get("batch_max_predict_s", 6 * 3600)))),
            raw=raw,
        )
        if not cfg.service_name.replace("-", "").replace("_", "").isalnum():
            raise SystemExit("service_name may hold only letters, digits, - and _")
        for tid, t in (raw.get("tasks") or {}).items():
            d = rel(t["dir"])
            contract = Contract.load(d / "contract.yaml")
            if contract.id != tid:
                raise SystemExit(f"task {tid!r}: contract id is {contract.id!r}")
            cfg.tasks[tid] = TaskBinding(tid, d, rel(t["inputs"]), rel(t["answers"]), contract,
                                         rel(t["inputs_dir"]) if t.get("inputs_dir") else None,
                                         rel(t["answers_dir"]) if t.get("answers_dir") else None,
                                         rel(t["test_inputs_dir"]) if t.get("test_inputs_dir") else None)
        if cfg.backend not in ("docker", "podman", "bwrap", "local", "modal"):
            raise SystemExit("sandbox.backend must be docker, podman, bwrap, modal or local")
        if cfg.backend == "modal":
            cfg.modal = ModalSettings.parse(raw.get("modal"), cfg.node_name)
            # Evaluations run side by side, each in its own Modal container.
            cfg.max_parallel = max(1, cfg.modal.max_jobs)
        if cfg.batch_families and cfg.sealed:
            # A provider's data: a batched model sees every task's inputs at once.
            raise SystemExit("batch_families is for public-data nodes; the sealed node can't batch")
        if cfg.backend == "local" and not cfg.allow_unisolated:
            raise SystemExit("sandbox.backend local is NOT isolated; set "
                             "sandbox.i_understand_local_backend_is_not_isolated: true "
                             "only for tests on synthetic data")
        cfg.state_dir.mkdir(parents=True, exist_ok=True)
        return cfg

    @property
    def sealed(self) -> bool:
        """The confidential-computing node (Confidential Space, one H100)."""
        return self.backend == "bwrap"

    @property
    def compiler_tasks(self) -> frozenset[str]:
        if self.backend == "modal":
            return frozenset(self.modal.vep_compiler_tasks)
        return frozenset()

    def save_raw(self) -> None:
        save_yaml(self.path, self.raw)


def save_yaml(path: Path, raw: dict) -> None:
    """Write config.yaml readable only by the operator (it holds the hub secret)."""
    path.write_text("# bmb-eval node configuration. Provider-local; never commit.\n"
                    + yaml.safe_dump(raw, sort_keys=False))
    os.chmod(path, 0o600)
