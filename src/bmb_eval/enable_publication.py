"""Conditional publication of the one Enable v7 manifest, never a change of permissions.

Requires an independently drained, operator-held window. A precondition fences
other conditional writers but cannot stop a legacy client from overwriting later.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .enable_shared import TASK

STOP = ("Could not confirm the Enable handoff. Stop and contact the operator to reconcile "
        "the release and storage versions. Do not retry.")
PENDING = "enable-v7.pending"


def require_clear(home):
    try:
        (home / PENDING).lstat()
    except FileNotFoundError:
        return
    except OSError:
        pass
    raise SystemExit(STOP)


def _sync(folder):
    fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _exclusive_record(path, previous):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as out:
        json.dump({"previous_generation": previous}, out)
        out.flush()
        os.fsync(fd)
        identity = os.fstat(fd)
    _sync(path.parent)
    return identity


def verify_journal(journal, state, *, absent=False, initial=False):
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(journal, flags), "rb") as src:
            stored = os.fstat(src.fileno())
            if absent or not stat.S_ISREG(stored.st_mode) or stored.st_size > 1 << 20:
                raise SystemExit(STOP)
            body = src.read((1 << 20) + 1)
            if initial:
                body = json.dumps(json.loads(body), indent=2).encode()
            if body != json.dumps(state, indent=2).encode():
                raise SystemExit(STOP)
    except FileNotFoundError:
        if not absent:
            raise SystemExit(STOP) from None
    except (OSError, ValueError, RecursionError):
        raise SystemExit(STOP) from None


@dataclass(frozen=True)
class Intent:
    """Retain a non-secret crash barrier independent of the mutable provider journal."""
    path: Path
    identity: os.stat_result
    previous: int

    @classmethod
    def start(cls, home, previous):
        path = home / PENDING
        try:
            return cls(path, _exclusive_record(path, previous), previous)
        except OSError:
            raise SystemExit(STOP) from None

    def _verify_intent(self):
        current = self.path.lstat()
        if (not os.path.samestat(self.identity, current)
                or self.identity.st_size != current.st_size
                or self.identity.st_ctime_ns != current.st_ctime_ns):
            raise SystemExit(STOP)

    def verify(self, journal, state):
        try:
            self._verify_intent()
            verify_journal(journal, state)
        except OSError:
            raise SystemExit(STOP) from None

    def complete(self, generation):
        # Never overwrite a previous confirmation. If interrupted, a surviving
        # pending file still requires manual reconciliation.
        try:
            receipt = self.path.with_name(f"enable-v7-{generation}.confirmed")
            self._verify_intent()
            _exclusive_record(receipt, self.previous)
            self._verify_intent()
            self.path.unlink()
            # The receipt was synced first. A crash that restores the pending
            # name only forces reconciliation, never a second automatic upload.
        except OSError:
            raise SystemExit(STOP) from None


def verify_activation(reply, state, *, existing):
    # HubStore.activate issues a secret only once, for a brand-new binding.
    keys = {"task", "node_id"} if existing else {"task", "node_id", "secret"}
    if (type(reply) is not dict or reply.keys() != keys or reply["task"] != TASK
            or not isinstance(reply["node_id"], str) or not re.fullmatch("node_[0-9a-f]{12}", reply["node_id"])):
        raise SystemExit(STOP)
    if existing:
        if reply["node_id"] != state["node_id"]:
            raise SystemExit(STOP)
    elif not isinstance(reply["secret"], str) or not re.fullmatch(r"bmbn_[a-zA-Z0-9_-]{43}", reply["secret"]):
        raise SystemExit(STOP)


def verify_notification(reply):
    if type(reply) is not dict or reply.keys() != {"ok"} or reply["ok"] is not True:
        raise SystemExit(STOP)


def _storage(project, *args):
    # Only the final, bounded encrypted manifest uses this path. A timeout or
    # lost acknowledgement is indeterminate. Never fall back to unconditional cp.
    env = {**os.environ, "CLOUDSDK_STORAGE_MAX_RETRIES": "0",
           "CLOUDSDK_STORAGE_PROCESS_COUNT": "1", "CLOUDSDK_STORAGE_THREAD_COUNT": "1",
           "CLOUDSDK_STORAGE_PREFERRED_API": "json", "CLOUDSDK_STORAGE_USE_GRPC_IF_AVAILABLE": "False",
           "CLOUDSDK_STORAGE_RESUMABLE_THRESHOLD": "128M",
           "CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_ENABLED": "False"}
    try:
        result = subprocess.run(
            ["gcloud", "storage", *args, "--quiet", "--project", project],
            env=env, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180,
            stdout=subprocess.DEVNULL if args[0] == "cp" else subprocess.PIPE)
    except (OSError, subprocess.SubprocessError):
        raise SystemExit(STOP) from None
    if result.returncode:
        raise SystemExit(STOP)
    return result.stdout


def _metadata(project, uri):
    # One fixed, raw metadata projection, not a listing or object download.
    out = _storage(project, "objects", "describe", uri, "--raw", "--format=value(generation,md5Hash)")
    if not isinstance(out, bytes) or len(out) > 64:
        raise SystemExit(STOP)
    m = re.fullmatch(rb"([1-9][0-9]{0,18})\t([A-Za-z0-9+/]{22}==)\r?\n?", out)
    if not m or int(m[1]) >= 1 << 63:
        raise SystemExit(STOP)
    return int(m[1]), m[2].decode("ascii")


@dataclass(frozen=True)
class Publication:
    project: str
    bucket: str
    uri: str
    previous: int
    check_release: Callable[[], bool]

    def recheck(self):
        if not self.check_release():
            raise SystemExit(STOP)
        if self.previous and _metadata(self.project, self.uri)[0] != self.previous:
            raise SystemExit(STOP)

    def publish(self, path, uri):
        if uri != self.uri:
            raise SystemExit(STOP)
        self.recheck()
        # GCS transport checksum of ciphertext, not an authenticity decision.
        with path.open("rb") as src:
            digest = hashlib.file_digest(src, lambda: hashlib.md5(usedforsecurity=False))
        checksum = base64.b64encode(digest.digest()).decode("ascii")
        _storage(self.project, "cp", str(path), uri, f"--if-generation-match={self.previous}",
                 f"--content-md5={checksum}")
        generation, actual = _metadata(self.project, uri)
        if generation == self.previous or actual != checksum or not self.check_release():
            raise SystemExit(STOP)
        return generation, checksum

    def confirm(self, receipt):
        if not self.check_release() or _metadata(self.project, self.uri) != receipt:
            raise SystemExit(STOP)


def prepare(state, hub, project, region, code, conf, check_release, unattended, ask):
    from .sealed_shards import MANIFEST_SUFFIX
    if (unattended or conf.get("upload_only") is not True or conf.get("pilot_project") is not None
            or "shared_enable_v6" in conf or conf.get("pilot_task") != TASK
            or type(conf.get("bundle_format")) is not int or conf["bundle_format"] != 3):
        raise SystemExit("Enable v7 requires interactive approval in upload-only mode. Nothing was uploaded.")
    namespace = hashlib.sha256(("bmb-stream:" + code).encode()).hexdigest()[:16]
    bucket = f"gs://{project}-bmb-s-{namespace}"
    uri = f"{bucket}/bmb/{TASK}{MANIFEST_SUFFIX}"
    existing = any(k in state for k in ("stream_resources", "stream_created", "tasks", "node_id", "secret"))
    if existing:
        if any(not isinstance(state.get(k), dict) or state[k].keys() != {TASK}
               for k in ("stream_resources", "stream_created", "tasks")):
            raise SystemExit(STOP)
        prior = state["tasks"][TASK]
        created = state["stream_created"][TASK]
        reservation = {"namespace": namespace, "project": project, "region": region}
        if (state.get("hub") != hub or state.get("project") != project or state.get("region") != region
                or any(not isinstance(state.get(k), str) or not state[k].strip() for k in ("node_id", "secret"))
                or not isinstance(prior, dict) or prior.get("code") != code
                or type(prior.get("version")) is not int or prior["version"] not in (6, 7)
                or state["stream_resources"][TASK] != reservation or not isinstance(created, list)
                or len(created) != 4 or not all(k in created for k in ("ring", "key", "bucket", "pool"))):
            raise SystemExit(STOP)
    if ask("Has the operator confirmed scoring is drained and every other uploader, "
           "including older clients, is on hold for this handoff? [y/N] ") not in ("y", "yes"):
        raise SystemExit("Wait for the operator's exclusive upload window. Nothing was uploaded.")
    # Only a genuinely new enrollment uses create-only. Even a missing object on
    # an existing installation needs reconciliation, not a blind first upload.
    generation = _metadata(project, uri)[0] if existing else 0
    return Publication(project, bucket, uri, generation, check_release)
