"""Confidential mode: BioModelBench runs the node, the provider keeps the key.

The provider runs `bmb-eval connect-confidential` once per task, on any
machine with their data and Google Cloud access. It checks and splits the
data exactly like `connect`, shows the same approval summary, then seals
everything the node needs into one encrypted bundle in the provider's own
bucket:

    task/      contract.yaml, score.py (what the provider approved)
    data/      inputs_validation/, inputs_test/, answers.parquet, answers_files/
    node.json  hub url, node id and secret (only the sealed node can post results)

The bundle key is wrapped by the provider's Cloud KMS key, which Google
releases only to a Confidential Space workload whose hardware-attested claims
match the provider's rule: production image, debugging off, exactly the
BioModelBench image digest they approved (and, for the GPU preview, the H100
in confidential-computing mode).

BioModelBench runs that image (`bmb-eval confidential-node`) on its own
machine. It unseals the provider's tasks into memory (tmpfs, never disk),
runs the security self-test, then works like any node: pull jobs, sandbox
each stage (bubblewrap), post gated scores. Quotas and final-evaluation
counts are kept in the provider's bucket, encrypted, where only the attested
workload can write. It exits when idle; the VM then stops.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path

import yaml

from . import progress

PREFIX = "bmb"                    # object prefix in the provider's bucket
POOL_ID = "bmb-eval"              # workload identity pool in the provider's project
PROVIDER_ID = "attestation"
LOCATION = "us-central1"
MIN_GCLOUD = (450, 0)             # 400 lacks `gcloud storage buckets`; 450 and 500 tested
TOKEN = "/run/container_launcher/attestation_verifier_claims_token"
IDLE_EXIT_S = int(os.environ.get("BMB_IDLE_EXIT_S", "1200"))


# ------------------------------------------------------------- sealing

def encrypt(dek: bytes, plaintext: bytes, aad: str) -> bytes:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce = os.urandom(12)
    return nonce + AESGCM(dek).encrypt(nonce, plaintext, aad.encode())


def decrypt(dek: bytes, blob: bytes, aad: str) -> bytes:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    return AESGCM(dek).decrypt(blob[:12], blob[12:], aad.encode())


@contextlib.contextmanager
def _bundle_dir(name, parent=None):
    """Pin each directory while walking it; never follow links between checks and reads."""
    if stat.S_ISLNK(os.lstat(name, dir_fd=parent).st_mode):
        raise ValueError("link in approved data or task")
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def _write_bundle(tar, task_dir, data_dir, node, task_files=None):
    def add(parent, name, arcname, *, file_only=False):
        info = os.lstat(name, dir_fd=parent)
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("link in approved data or task")
        member = tarfile.TarInfo(arcname)
        if stat.S_ISDIR(info.st_mode) and not file_only:
            with _bundle_dir(name, parent) as directory:
                if arcname.startswith("data/"):
                    member.type = tarfile.DIRTYPE
                    member.mode = 0o755
                    tar.addfile(member)
                for child in sorted(os.listdir(directory)):
                    if child != "__pycache__" or arcname.startswith("data/"):
                        add(directory, child, f"{arcname}/{child}")
            return
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("expected regular file or directory")
        # prepare hard-links pass-through files into both splits. Emit an independent
        # regular member from each open file, without enabling tar's link traversal.
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(name, flags, dir_fd=parent), "rb") as src:
            if not os.path.samestat(info, os.fstat(src.fileno())):
                raise ValueError("file changed during packaging")
            member.size = info.st_size
            tar.addfile(member, src)

    with _bundle_dir(task_dir) as root:
        if task_files is None:
            for name in sorted(os.listdir(root)):
                if name != "__pycache__":
                    add(root, name, f"task/{name}")
        else:
            for name in task_files:
                path = Path(name)
                if not path.parts or path.is_absolute() or ".." in path.parts:
                    raise ValueError("invalid task file name")
                with contextlib.ExitStack() as stack:
                    parent = root
                    for part in path.parts[:-1]:
                        parent = stack.enter_context(_bundle_dir(part, parent))
                    add(parent, path.name, f"task/{path.as_posix()}", file_only=True)

    with _bundle_dir(data_dir) as root:
        present = set(os.listdir(root))
        for name in ("inputs_validation", "inputs_test", "inputs", "answers.parquet", "answers_files"):
            if name in present:
                add(root, name, f"data/{name}")
    raw = json.dumps(node).encode()
    ti = tarfile.TarInfo("node.json")
    ti.size = len(raw)
    tar.addfile(ti, io.BytesIO(raw))


def pack(task_dir: Path, data_dir: Path, node: dict) -> bytes:
    """The sealed bundle's plaintext: a gzipped tar of task/, data/ and node.json."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        _write_bundle(tar, task_dir, data_dir, node)
    return buf.getvalue()


def unpack(plaintext: bytes, task_dest: Path, data_dest: Path) -> dict:
    """Extract a sealed bundle; returns node.json. Rejects links and paths
    outside task/ and data/."""
    with gzip.GzipFile(fileobj=io.BytesIO(plaintext), mode="rb") as src:
        return _unpack_tar(src, task_dest, data_dest)


def _unpack_tar(src, task_dest, data_dest):
    node = None
    with tarfile.open(fileobj=src, mode="r|", bufsize=256 << 10) as tar:
        for m in tar:
            parts = Path(m.name).parts
            if m.name.startswith("/") or ".." in parts or not (m.isfile() or m.isdir()):
                raise ValueError(f"unsafe member in sealed bundle: {m.name!r}")
            if m.name == "node.json":
                if node is not None or not m.isfile() or m.size > 64 << 10:
                    raise ValueError("invalid sealed bundle metadata")
                node = json.loads(tar.extractfile(m).read())
                continue
            top, rest = parts[0], Path(*parts[1:]) if len(parts) > 1 else Path()
            base = {"task": task_dest, "data": data_dest}.get(top)
            if base is None:
                raise ValueError(f"unexpected member in sealed bundle: {m.name!r}")
            out = base / rest
            if m.isdir():
                out.mkdir(parents=True, exist_ok=True)
                continue
            out.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(m) as src, open(out, "wb") as dst:
                shutil.copyfileobj(src, dst)
            os.chmod(out, 0o600)
    if node is None:
        raise ValueError("sealed bundle has no node.json")
    return node


def pack_stream(out, task_dir, data_dir, node, key, wrapped, task_files):
    """Only authenticated ciphertext reaches out; no full tar or plaintext copy on disk."""
    from .sealed_stream import Writer
    enc = Writer(out, node["task"], key, wrapped)
    with gzip.GzipFile(fileobj=enc, mode="wb", compresslevel=1, mtime=0) as gz, \
            tarfile.open(fileobj=gz, mode="w|", bufsize=256 << 10) as tar:
        _write_bundle(tar, task_dir, data_dir, node, sorted(task_files))
    enc.finish()


def unpack_stream(src, task, unwrap, task_dir, data_dir):
    """Caller uses a fresh enclave-only staging folder; never serve a partial result."""
    from .sealed_stream import Reader
    with io.BufferedReader(Reader(src, task, unwrap)) as frames, \
            gzip.GzipFile(fileobj=frames, mode="rb") as gz:
        node = _unpack_tar(gz, task_dir, data_dir)
        # Tar readers stop at an end marker. Also check gzip's checksum and
        # secretstream's required final record before publishing extracted files.
        while gz.read(1 << 20):
            pass
        if not frames.raw.done or node.get("task") != task:
            raise ValueError("incomplete or mismatched sealed bundle")
        return node


def attestation_condition(digest: str, workload_sa: str, gpu_preview: bool,
                          signing_key: str | None = None) -> str:
    """The provider's rule: which attested workloads may use their key. The image is the
    approved digest or, with `signing_key` ("<algorithm>:<sha256 of the public key, hex>"),
    any image BioModelBench signed with that release key (Confidential Space checks the
    signature and reports it in the token), so a new release needs no new approval."""
    if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError("invalid attestation image digest")
    if not isinstance(workload_sa, str) or not re.fullmatch(
            r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", workload_sa):
        raise ValueError("invalid attestation workload service account")
    if signing_key is not None and (not isinstance(signing_key, str)
                                    or not re.fullmatch(r"[A-Z0-9_]{1,40}:[0-9a-f]{64}", signing_key)):
        raise ValueError("invalid attestation signing key")
    support = "'STABLE' in assertion.submods.confidential_space.support_attributes"
    if gpu_preview:
        # Confidential Space on GPUs is a preview ('EXPERIMENTAL' image): accept
        # it only with the H100 attested in confidential-computing mode.
        support = (f"({support} || 'EXPERIMENTAL' in assertion.submods.confidential_space."
                   "support_attributes) && assertion.submods.nvidia_gpu.cc_mode == 'ON'")
    image = f"assertion.submods.container.image_digest == '{digest}'"
    if signing_key:
        image = (f"({image} || ['{signing_key}'].exists(k, k in assertion.submods.container."
                 "image_signatures.map(s, s.signature_algorithm + ':' + s.key_id)))")
    return (f"assertion.swname == 'CONFIDENTIAL_SPACE' && {support} "
            f"&& assertion.dbgstat == 'disabled-since-boot' "
            f"&& {image} "
            f"&& '{workload_sa}' in assertion.google_service_accounts")


# ------------------------------------------------------- provider side

def trusts_release_key(args, conf: dict, isolated: bool) -> bool:
    """Whether this approval also covers later signed releases. Only when the provider asks
    for it (--auto-update): by default their key opens for the approved digest alone."""
    if getattr(args, "auto_update", False) and getattr(args, "pin_version", False):
        raise SystemExit("Choose one of --auto-update and --pin-version (the default).")
    return bool(conf.get("signing_key")) and not isolated and bool(getattr(args, "auto_update", False))


TLS_HELP = ("gcloud couldn't verify Google's HTTPS certificate. If your network inspects HTTPS "
            "(with your organization's own certificate authority), point gcloud to it:\n"
            "    gcloud config set core/custom_ca_certs_file /path/to/your-company-ca.pem\n"
            "then run the same command again.")


class GcloudError(SystemExit):
    pass


def _gcloud(*args: str, project: str | None = None, input: bytes | None = None,
            check: bool = True) -> str:
    cmd = ["gcloud", *args, "--quiet", *(["--project", project] if project else [])]
    for _ in range(18):          # a service enabled moments ago takes a minute or two to work
        r = subprocess.run(cmd, input=input, capture_output=True)
        if r.returncode == 0 or not _just_enabled(r.stderr):
            break
        time.sleep(10)
    if check and r.returncode != 0:
        lines = r.stderr.decode(errors="replace").strip().splitlines()
        # gcloud's own "ERROR: (gcloud.x) ..." lines say what went wrong; the rest is detail.
        msg = [ln for ln in lines if ln.startswith("ERROR:")] or lines[-4:]
        if any(t in ln for ln in lines for t in ("CERTIFICATE_VERIFY_FAILED", "SSLError")):
            raise GcloudError(TLS_HELP + "\n  " + "\n  ".join(msg)[:400])
        raise GcloudError(f"Google Cloud refused `gcloud {' '.join(args[:3])}`:\n  " + "\n  ".join(msg))
    return r.stdout.decode().strip()


def _just_enabled(stderr: bytes) -> bool:
    return any(m in stderr for m in (b"SERVICE_DISABLED", b"has not been used in project",
                                     b"it is disabled"))


def _exists(*args: str, project: str, strict: bool = False) -> bool:
    for _ in range(18):
        r = subprocess.run(["gcloud", *args, "--quiet", "--project", project], capture_output=True)
        if r.returncode == 0:
            return True
        if not _just_enabled(r.stderr):
            bucket_missing = (args[:3] == ("storage", "buckets", "describe") and len(args) >= 4 and
                              r.stderr.strip() == ("ERROR: (gcloud.storage.buckets.describe) " +
                                                   args[3] + " not found: 404.").encode())
            if strict and not bucket_missing and not re.search(rb"(?:\) NOT_FOUND:|\bHTTP(?:Error| status)?\s*[:=]?\s*404\b|"
                                        rb"\b404 (?:Not Found|Client Error)\b)", r.stderr, re.I):
                raise GcloudError("Cannot verify whether the dedicated resource exists. "
                                  "Check permissions and retry; its name was not assumed free.")
            return False
        time.sleep(10)
    if strict:
        raise GcloudError("Cannot verify the dedicated resource while its API is unavailable.")
    return False


def _enable_provider_apis(project):
    _gcloud("services", "enable", "cloudkms.googleapis.com", "storage.googleapis.com",
            "iam.googleapis.com", "sts.googleapis.com", project=project)


def check_gcloud(project: str | None = None) -> None:
    if not shutil.which("gcloud"):
        raise SystemExit("This needs the Google Cloud CLI (gcloud): https://cloud.google.com/sdk/docs/install")
    r = subprocess.run(["gcloud", "version", "--format=json"], capture_output=True)
    try:
        version = json.loads(r.stdout)["Google Cloud SDK"]
        old = tuple(map(int, version.split(".")[:2])) < MIN_GCLOUD
    except (ValueError, KeyError, TypeError):
        version, old = "unknown", False
    if old:
        raise SystemExit(f"Your Google Cloud CLI is version {version}; this needs "
                         f"{MIN_GCLOUD[0]} or newer. Update it (`gcloud components update`, or "
                         "your package manager) and run the same command again.")
    r = subprocess.run(["gcloud", "auth", "print-access-token"], capture_output=True)
    if r.returncode:
        if b"CERTIFICATE_VERIFY_FAILED" in r.stderr or b"SSLError" in r.stderr:
            raise SystemExit(TLS_HELP)
        raise SystemExit("Log in to Google Cloud first:  gcloud auth login")
    if project:     # a mistyped project, or one you can't manage, shows now, not after approving
        try:
            _gcloud("services", "list", "--enabled", "--limit", "1",
                    "--format=value(config.name)", project=project)
        except GcloudError as e:
            if str(e).startswith(TLS_HELP):
                raise
            raise SystemExit(f"Can't use Google Cloud project '{project}'. Check its ID and that "
                             f"you have the roles in the guide.\n{e}") from None


def setup_provider_cloud(project: str, digest: str, workload_sa: str, gpu_preview: bool,
                         region: str = LOCATION, *, namespace: str | None = None,
                         created=(), record_created=None, signing_key: str | None = None) -> dict:
    """Key, bucket and attestation rule in the provider's project (idempotent).
    Returns the non-secret pointers the node needs."""
    if namespace is not None and (len(namespace)!=16 or any(x not in "0123456789abcdef" for x in namespace)):
        raise ValueError("invalid dedicated resource namespace")
    condition = attestation_condition(digest, workload_sa, gpu_preview, signing_key)
    ring = "bmb" if namespace is None else "bmb-s-"+namespace
    pool_id = POOL_ID if namespace is None else ring
    # First: a new project has none of these on.
    _enable_provider_apis(project)
    bucket = f"gs://{project}-bmb-data" if namespace is None else f"gs://{project}-{ring}"
    key = f"projects/{project}/locations/{region}/keyRings/{ring}/cryptoKeys/data"
    def ensure(name, group, resource, shared=(), options=()):
        describe = (*group, "describe", resource, *shared)
        if namespace is None:
            if _exists(*describe, project=project):
                return
        elif name in created:
            if not _exists(*describe, project=project, strict=True):
                raise GcloudError("A previously created pilot resource is missing. Stopped.")
            return
        # For a pilot, only successful, exclusive creates are ours. A resource
        # appearing between the first lookup and now must never be adopted.
        _gcloud(*group, "create", resource, *shared, *options, project=project)
        if namespace is not None and record_created is not None:
            record_created(name)

    ensure("ring", ("kms","keyrings"), ring, ("--location",region))
    ensure("key", ("kms","keys"), "data", ("--keyring",ring,"--location",region),
           ("--purpose","encryption"))
    ensure("bucket", ("storage","buckets"), bucket, options=("--location",region,
           "--uniform-bucket-level-access","--public-access-prevention"))
    ensure("pool", ("iam","workload-identity-pools"), pool_id, ("--location","global"),
           ("--display-name","BioModelBench evaluation"))
    # The pool's name carries the project number ("projects/<number>/locations/..."), so
    # `projects describe` (another API and another role) isn't needed.
    pool = _gcloud("iam", "workload-identity-pools", "describe", pool_id, "--location", "global",
                   "--format=value(name)", project=project)
    num = pool.split("/")[1]
    if namespace is not None:
        # GCS names are global. Do not change even a same-named bucket outside
        # this project. Retain previous object generations within this pilot.
        owner = _gcloud("storage","buckets","describe",bucket,"--raw","--format=value(projectNumber)",project=project)
        if not num.isdigit() or owner.strip()!=num:
            raise GcloudError("Dedicated pilot bucket ownership did not match; no bucket settings changed.")
        _gcloud("storage","buckets","update",bucket,"--versioning",project=project)
    member = f"principalSet://iam.googleapis.com/{pool}/*"
    verb = ("update-oidc" if _exists("iam", "workload-identity-pools", "providers", "describe",
                                     PROVIDER_ID, "--location", "global",
                                     "--workload-identity-pool", pool_id, project=project,
                                     strict=namespace is not None)
            else "create-oidc")
    try:
        _gcloud("iam", "workload-identity-pools", "providers", verb, PROVIDER_ID,
                "--location", "global", "--workload-identity-pool", pool_id,
                "--issuer-uri", "https://confidentialcomputing.googleapis.com/",
                "--allowed-audiences", "https://sts.googleapis.com",
                "--attribute-mapping", "google.subject=assertion.sub",
                "--attribute-condition", condition,
                project=project)
    except GcloudError as e:
        # Google says only "Precondition check failed" when an organization policy
        # restricts which identity providers may be trusted.
        if "FAILED_PRECONDITION" in str(e) or "workloadIdentityPoolProviders" in str(e):
            raise GcloudError(
                f"{e}\n\nYour organization probably limits which identity providers projects may "
                "trust (the organization policy iam.workloadIdentityPoolProviders). Ask your Google "
                f"Cloud administrator to allow https://confidentialcomputing.googleapis.com/ (Google "
                f"Confidential Space) for project {project}, then run the same command again.") from None
        raise
    # Decrypt the bundle; encrypt + decrypt the node's own state (quotas, final counts).
    _gcloud("kms", "keys", "add-iam-policy-binding", "data", "--keyring", ring,
            "--location", region, "--member", member,
            "--role", "roles/cloudkms.cryptoKeyEncrypterDecrypter", project=project)
    _gcloud("storage", "buckets", "add-iam-policy-binding", bucket, "--member", member,
            "--role", "roles/storage.objectAdmin", project=project)
    return {"PROVIDER_PROJECT_NUMBER": num, "POOL": pool_id, "PROVIDER_ID": PROVIDER_ID,
            "KEY": key, "BUCKET": bucket}


def upload_sealed(project: str, key: str, bucket: str, task: str, plaintext: bytes) -> None:
    dek = os.urandom(32)
    with tempfile.TemporaryDirectory() as tmp:
        t = Path(tmp)
        _gcloud("kms", "encrypt", "--key", key, "--plaintext-file=-",
                "--ciphertext-file", str(t / "dek.enc"), project=project, input=dek)
        (t / "bundle.enc").write_bytes(encrypt(dek, plaintext, aad=task))
        _gcloud("storage", "cp", str(t / "bundle.enc"), f"{bucket}/{PREFIX}/{task}.tar.enc",
                project=project)
        _gcloud("storage", "cp", str(t / "dek.enc"), f"{bucket}/{PREFIX}/{task}.dek.enc",
                project=project)


def upload_stream(project, key, bucket, task_dir, data_dir, node, task_files):
    """Publish key envelope and payload as one atomically finalized GCS object."""
    dek = os.urandom(32)
    with tempfile.TemporaryDirectory() as tmp:
        t = Path(tmp)
        # The previous provider client used a temporary plaintext DEK file.
        # Pass it via stdin instead. Only its KMS ciphertext is written here.
        _gcloud("kms","encrypt","--key",key,"--plaintext-file=-",
                "--ciphertext-file",str(t/"wrapped"),project=project,input=dek)
        path = t/"bundle.sealed"
        with path.open("xb") as f:
            pack_stream(f, task_dir, data_dir, node, dek, (t/"wrapped").read_bytes(), task_files)
        print(f"Encrypted {progress.human_bytes(path.stat().st_size)} locally. Uploading to your bucket.", flush=True)
        _gcloud("storage","cp",str(path),f"{bucket}/{PREFIX}/{node['task']}.tar.enc",project=project)


def cmd_connect_confidential(args) -> None:
    from .cli import SetupSteps
    steps = SetupSteps()
    try:
        _connect_confidential(args, steps)
    except BaseException as e:
        steps.failed(e)
        raise


def _connect_confidential(args, steps) -> None:
    with contextlib.ExitStack() as scratch:
        _connect_with_scratch(args, steps, scratch)


def _write_json_atomic(path: Path, obj: dict) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def _connect_with_scratch(args, steps, scratch) -> None:
    import fcntl
    from http.client import HTTPException
    from . import enable_publication, enable_shared
    from .cli import _ask, _summary, _user_path, data_problems, write_task_files
    from .config import TaskBinding
    from .contract import Contract
    from .node import HubAPI, HubError, parse_connect
    from .prepare import DataError, apply_split, prepare

    home = Path(args.dir).expanduser().resolve()
    home.mkdir(parents=True, exist_ok=True)
    os.chmod(home, 0o700)
    journal_lock = scratch.enter_context((home / "provider.lock").open("a"))
    fcntl.flock(journal_lock, fcntl.LOCK_EX)
    enable_publication.require_clear(home)
    state_path = home / "provider.json"
    initial_absence = not state_path.exists()
    state = {} if initial_absence else json.loads(state_path.read_text())
    if not isinstance(state, dict) or not isinstance(state.get("tasks", {}), dict):
        raise SystemExit("Invalid installation record. Stop and contact the operator.")
    hub_url, code = parse_connect(args.code, args.hub or state.get("hub"))
    if enable_shared.TASK in state.get("tasks", {}) and (
            state.get("hub") != hub_url or not isinstance(state["tasks"][enable_shared.TASK], dict)
            or state["tasks"][enable_shared.TASK].get("code") != code):
        raise SystemExit("Enable installation mismatch. Stop and contact the operator.")
    steps.hub, steps.code = hub_url, code
    project = args.project or state.get("project")
    region = args.region or state.get("region") or LOCATION
    if not project:
        raise SystemExit("Add --project <your Google Cloud project id>.")
    steps.at("gcloud_check")
    check_gcloud(project)

    steps.at("fetch_task")
    api = HubAPI(hub_url, state.get("secret"))
    atlas_mapping = getattr(args, "atlas_mapping", None)
    isolated = getattr(args, "require_streaming", False) or atlas_mapping is not None
    try:
        pkg = api.enrollment(code)
        from urllib.parse import quote
        query = "?task=" + quote(pkg["task"],safe="") if isolated else ""
        conf = api._req("GET", "/v1/confidential" + query)
    except HubError as e:
        if enable_shared.TASK in state.get("tasks", {}) or code in str(e):
            raise SystemExit(enable_publication.STOP) from None
        raise SystemExit(f"Couldn't use that connect link: {e}")
    if isolated and (conf.get("bundle_format") not in (2, 3) or conf.get("pilot_task") != pkg["task"]):
        raise SystemExit("The certified streaming image isn't available. Nothing was uploaded.")
    expected_image = getattr(args, "expect_image_digest", None)
    if expected_image and conf.get("digest") != expected_image:
        raise SystemExit("The image changed after provenance verification. Nothing was uploaded; retry verification.")
    if isolated and set(state.get("tasks",{})) - {pkg["task"]}:
        raise SystemExit("This installation serves other tasks. Use a separate BMB_DIR for this enrollment.")
    expected = getattr(args, "expect_contract_sha256", None)
    if expected and hashlib.sha256(pkg["files"]["contract.yaml"].encode()).hexdigest() != expected:
        raise SystemExit("The task revision changed. Nothing was uploaded; contact the operator.")
    if atlas_mapping is not None:
        from .atlas_intake import verify_release
        if args.yes:
            raise SystemExit("Atlas uploads require interactive review.")
        verify_release(home, hub_url, pkg, conf, project, scratch)
    publication = intent = None
    if pkg["task"] == enable_shared.TASK:
        previous = state.get("tasks", {}).get(enable_shared.TASK, {}).get("version")
        if (type(pkg.get("version")) is not int or pkg["version"] not in (6, 7)
                or (previous == 7 and pkg["version"] != 7)
                or (pkg["version"] == 7 and (not isolated or conf.get("bundle_format") != 3))):
            raise SystemExit("Unexpected Enable package or format. Stop and contact the operator.")
    enable_v7 = pkg["task"] == enable_shared.TASK and pkg["version"] == 7
    if enable_v7:
        if not enable_shared.reviewed_enrollment([(7, json.dumps(pkg["files"]))]):
            raise SystemExit("Unrecognized Enable package. Nothing was uploaded.")

        def snapshots(settings, package):
            return json.dumps([settings, package], sort_keys=True, separators=(",", ":"), allow_nan=False)

        approved = snapshots(conf, pkg)

        def check_journal():
            if intent:
                intent.verify(state_path, state)
            else:
                enable_publication.verify_journal(state_path, state)

        def same_release():
            try:
                check_journal()
                current = HubAPI(hub_url, state.get("secret"))
                matches = snapshots(current._req("GET", "/v1/confidential" + query),
                                    current.enrollment(code)) == approved
                check_journal()
                return matches
            except (HubError, TypeError, ValueError, HTTPException, OSError):
                return False
        publication = enable_publication.prepare(
            state, hub_url, project, region, code, conf, same_release, args.yes, _ask)
        enable_publication.verify_journal(state_path, state, absent=initial_absence, initial=True)
    # Remember the hub and project now, so the next task's bare code works even if
    # this one stops at a data problem or isn't approved.
    state.update(hub=hub_url, project=project, region=region)
    _write_json_atomic(state_path, state)
    task = pkg["task"]
    print(f"Connecting to BioModelBench for task '{task}' (sealed: your data stays encrypted)...")
    task_dir = home / "tasks" / task
    task_dir.mkdir(parents=True, exist_ok=True)
    write_task_files(pkg["files"], task_dir)

    data_dir = home / "private" / task
    try:
        contract = Contract.load(task_dir / "contract.yaml")
        steps.at("data_check")
        source = _user_path(args.data)
        if atlas_mapping is not None:
            from .atlas_intake import convert
            source = convert(home, source, _user_path(atlas_mapping), pkg, scratch)
        data_bytes = progress.size_of(source) if source.exists() else 0
        t0 = progress.step(f"Checking your data ({progress.human_bytes(data_bytes)}) and preparing it "
                           "on this computer", progress.transfer_estimate(data_bytes, mb_per_s=25))
        from . import large_prepare
        large = isolated and large_prepare.supported(contract, source)
        if large:
            data_dir.parent.mkdir(parents=True, exist_ok=True)
            data_dir = Path(scratch.enter_context(tempfile.TemporaryDirectory(dir=data_dir.parent)))
        link_checks = {}
        if enable_v7:
            from .sealed_shards import PreparedLinks
            links = PreparedLinks(data_dir)
            link_checks["record_link"] = links.record
        if large:
            inputs_dir, test_dir, n_val, n_test = large_prepare.prepare_split(
                contract, source, data_dir, **link_checks)
            n_rows = n_val + n_test
        else:
            if atlas_mapping is not None:
                raise SystemExit("Converted export does not match the fixed-split schema; nothing uploaded.")
            inputs_dir, answers, n_rows = prepare(contract, source, data_dir)
            test_dir = None
            if contract.split:
                inputs_dir, test_dir, n_val, n_test = apply_split(contract, data_dir, **link_checks)
            binding = TaskBinding(task, task_dir, inputs_dir / "samples.parquet", answers, contract,
                                  inputs_dir, data_dir / "answers_files"
                                  if (data_dir / "answers_files").exists() else None, test_dir)
            if problems := data_problems(binding):
                raise DataError(problems)
        if isolated:
            if enable_v7 and (not contract.split or not n_val or not n_test):
                raise DataError(["Enable needs both validation and test rows. Nothing was uploaded."])
            # A vector needs one float64 per label in canonical predictions,
            # irrespective of how small the predictions parquet compresses.
            vector_bytes = sum(8*f.length for f in contract.outputs if f.type=="vector")
            counts = (("validation", n_val), ("test", n_test)) if contract.split else (("validation", n_rows),)
            for split, count in counts:
                if count * vector_bytes > contract.limits_for(split,sealed=True).max_predictions_mb << 20:
                    raise DataError([f"Full {split} predictions exceed this task's output limit. "
                                     "Contact the benchmark operator; do not trim the cohort."])
            dirs = ("inputs_validation","inputs_test","inputs","answers.parquet","answers_files")
            footprint = sum(progress.size_of(data_dir / d) for d in dirs if (data_dir/d).exists())
            footprint += sum((task_dir / name).stat().st_size for name in pkg["files"])
            if footprint > 88 << 30:
                raise DataError(["Cohort exceeds the streamed worker's plaintext capacity. "
                                 "Contact the operator; nothing was uploaded."])
            if conf.get("bundle_format") == 3:
                from .sealed_shards import prepared_stamps, upload_inventory
                try:
                    tables = [(data_dir / "answers.parquet", n_rows, contract.answers),
                              (inputs_dir / "samples.parquet", n_val if contract.split else n_rows, contract.inputs)]
                    if contract.split:
                        tables.append((test_dir / "samples.parquet", n_test, contract.inputs))
                    required = prepared_stamps(data_dir, tables)
                    inventory = upload_inventory(task_dir, data_dir, pkg["files"])
                    if enable_v7:
                        links.check(inventory, required)
                    if any(inventory.stamps.get(name) != stamp for name, stamp in required.items()):
                        raise ValueError("incomplete or changed prepared data")
                except (OSError, ValueError):
                    raise SystemExit("Unable to confirm the sealed file inventory within worker limits. "
                                     "Contact the operator; nothing was uploaded.") from None
            scratch_bytes = min(footprint, 1 << 30) if conf.get("bundle_format") == 3 else footprint
            if shutil.disk_usage(tempfile.gettempdir()).free < scratch_bytes + (128 << 20):
                raise DataError(["Insufficient local scratch space for the encrypted upload. "
                                 "Set TMPDIR to a private volume with more space and retry."])
    except DataError as e:
        print("\nThere's a problem with your data:")
        for p in e.problems:
            print(f"  • {p}")
        raise SystemExit("\nFix it and run the same command again.")
    progress.done(t0, f"Your data looks good ({n_rows:,} rows)")
    if contract.split:
        method = "Used your split" if contract.split.by_column else "Split at random"
        print(f"✓ {method} on this machine: {n_val:,} validation rows (scored during the "
              f"benchmark), {n_test:,} test rows (held out for final evaluations)")

    steps.at("review")
    progress.step("Your review: what you're agreeing to")
    if conf.get("upload_only"):
        print("Encrypted upload only. Evaluation compute is disabled; no job will run on upload.")
    print("\n" + _summary(contract, n_rows))
    if atlas_mapping is not None and contract.split:
        visible = ", ".join(m.name for m in contract.metrics if not m.final_only)
        print(f"  Validation returns:  {visible}. All other listed metrics are final-test only.")
    print(f"  Runs on:             BioModelBench's sealed machine (Google Confidential Space, "
          f"{conf.get('hardware', 'NVIDIA H100')}). Your data is encrypted with your own key in\n"
          f"                       your own Google Cloud project, and only this exact software can "
          f"open it:\n                       {conf['digest']}")
    if trusts_release_key(args, conf, isolated):
        print("                       or a later release BioModelBench signs with its release key\n"
              f"                       {conf['signing_key']}\n"
              "                       (you chose --auto-update: fixes and updates need no new approval\n"
              "                       from you; you can stop everything at any time by disabling your key)")
    else:
        print("                       (no other version can open it: for a later release, we'll ask you\n"
              "                       to run this command again and approve it)")
    if conf.get("source"):
        repo, _, commit = conf["source"].rpartition("@")
        print(f"                       built by Google Cloud Build from {repo}/tree/{commit}\n"
              f"                       (check it: curl -fsSL {hub_url}/verify-image.sh{query} | sh)")
    print()
    if not args.yes and _ask("Approve, encrypt and upload? [y/N] ") not in ("y", "yes"):
        raise SystemExit("Nothing was uploaded or shared. Run the same command again whenever you're ready.")

    if publication:
        publication.recheck()
    extra = {}
    if isolated:
        namespace = hashlib.sha256(("bmb-stream:"+code).encode()).hexdigest()[:16]
        ring = "bmb-s-"+namespace
        reservation = {"namespace":namespace, "project":project, "region":region}
        saved = state.get("stream_resources",{}).get(task)
        if saved and saved != reservation:
            raise SystemExit("This pilot's resource namespace belongs to a different project or region. Stopped.")
        if not saved:
            _enable_provider_apis(project)
            if (_exists("storage","buckets","describe",f"gs://{project}-{ring}",project=project,strict=True)
                    or _exists("kms","keyrings","describe",ring,"--location",region,project=project,strict=True)
                    or _exists("iam","workload-identity-pools","describe",ring,"--location","global",project=project,strict=True)):
                raise SystemExit("Dedicated names were already in use. No resources were adopted or changed. "
                                 "Retry from the original pilot installation, or contact the operator.")
            if publication:
                check_journal()
                state.setdefault("stream_created", {}).setdefault(task, [])
            state.setdefault("stream_resources",{})[task]=reservation
            _write_json_atomic(state_path, state)
        created = state.setdefault("stream_created",{}).setdefault(task,[])
        def record_created(name):
            if publication:
                check_journal()
            created.append(name)
            _write_json_atomic(state_path, state)
        extra={"namespace":namespace, "created":created, "record_created":record_created}
    steps.at("activate")
    if publication:
        check_journal()
        intent = enable_publication.Intent.start(home, publication.previous)
    confirmation = {"strict_ack": True} if publication else {}
    reconnect = publication is not None and state.get("node_id") == enable_shared.NODE
    reconnect_fields = {"upload_protocol":"enable-v7-1","upload_challenge":os.urandom(16).hex()} if reconnect else {}
    notify_fields = {}
    try:
        client = HubAPI(hub_url, state.get("secret"))
        if isolated:
            creds = client._req("POST", f"/v1/enroll/{code}",
                                {"name": f"sealed-{project}", "isolated": True, **reconnect_fields}, **confirmation)
        else:
            creds = client.activate(code, f"sealed-{project}")
    except (HubError, ValueError, TypeError, HTTPException, OSError) as e:
        if publication:
            raise SystemExit(enable_publication.STOP) from None
        if not isinstance(e, HubError):
            raise
        raise SystemExit(f"Couldn't finish connecting: {e}")
    if publication:
        if reconnect:
            if type(creds) is not dict:
                raise SystemExit(enable_publication.STOP)
            if creds.pop("upload_challenge", None) != reconnect_fields["upload_challenge"]:
                raise SystemExit(enable_publication.STOP)
            attempt = creds.pop("upload_attempt", None)
            if (type(attempt) is not str or len(attempt) != 32
                    or any(c not in "0123456789abcdef" for c in attempt)):
                raise SystemExit(enable_publication.STOP)
            notify_fields = {"upload_attempt": attempt}
        enable_publication.verify_activation(creds, state, existing=bool(publication.previous))
        check_journal()
    state.update(hub=hub_url, project=project, node_id=creds["node_id"])
    if "secret" in creds:
        state["secret"] = creds["secret"]
    state.setdefault("tasks", {})[task] = {"code": code, "data": str(_user_path(args.data)),
                                           "version": int(pkg.get("version", 1))}
    _write_json_atomic(state_path, state)
    if publication:
        intent.verify(state_path, state)

    steps.at("cloud_setup")
    t0 = progress.step(f"Setting up your key and storage in Google Cloud project {project}",
                       "1-2 minutes the first time, seconds after")
    try:
        if trusts_release_key(args, conf, isolated):
            extra["signing_key"] = conf["signing_key"]
        ptr = setup_provider_cloud(project, conf["digest"], conf["workload_sa"],
                                   bool(conf.get("gpu_preview")), region, **extra)
    except GcloudError as e:
        if publication:
            raise SystemExit(enable_publication.STOP) from None
        if "constraints/gcp.resourceLocations" in str(e):
            steps.reason = "region_blocked"
            raise SystemExit(f"Your organization doesn't allow Google Cloud resources in {region}. "
                             "Run the same command again with a region it allows, for example\n"
                             "    --region europe-west4      (or europe-west1, asia-northeast1, us-east1 ...)\n"
                             "Your data stays encrypted in that region; it works the same.") from None
        raise
    if publication:
        check_journal()
    progress.done(t0, "Key and storage ready")
    node = {"hub": hub_url, "node_id": state["node_id"], "secret": state["secret"], "task": task,
            "package_version": int(pkg.get("version", 1))}
    steps.at("upload")
    if isolated:
        t0 = progress.step("Encrypting the cohort in chunks, then uploading to your bucket")
        if conf.get("bundle_format") == 3:
            from .sealed_shards import upload_shards
            try:
                receipt = upload_shards(project, ptr["KEY"], ptr["BUCKET"], task_dir, data_dir,
                                        node, pkg["files"], _gcloud, inventory=inventory,
                                        publication=publication)
            except (GcloudError, OSError, ValueError):
                if publication:
                    raise SystemExit(enable_publication.STOP) from None
                raise
        else:
            upload_stream(project, ptr["KEY"], ptr["BUCKET"], task_dir, data_dir, node, pkg["files"])
    else:
        sealed = pack(task_dir, data_dir, node)
        t0 = progress.step(f"Encrypting on this computer and uploading {progress.human_bytes(len(sealed))}",
                           progress.transfer_estimate(len(sealed), mb_per_s=10))
        upload_sealed(project, ptr["KEY"], ptr["BUCKET"], task, sealed)
    progress.done(t0, "Encrypted copy uploaded")
    steps.at("notify")
    if publication:
        intent.verify(state_path, state)
    try:
        ack = HubAPI(hub_url, state["secret"])._req(
            "POST", "/v1/node/confidential", {**ptr, "digest": conf["digest"], **notify_fields,
            **({"signing_key": extra["signing_key"]} if extra.get("signing_key") else {})}, **confirmation)
    except (HubError, ValueError, TypeError, HTTPException, OSError) as e:
        if publication:
            raise SystemExit(enable_publication.STOP) from None
        if not isinstance(e, HubError):
            raise
        raise SystemExit(f"Uploaded, but couldn't tell BioModelBench: {e}. Run the same command again.")
    if publication:
        if reconnect and (type(ack) is not dict or ack.pop("upload_attempt",None)!=notify_fields["upload_attempt"]):
            raise SystemExit(enable_publication.STOP)
        enable_publication.verify_notification(ack)
        publication.confirm(receipt)
        intent.verify(state_path, state)
        intent.complete(receipt[0])
    if conf.get("upload_only"):
        print(f"\n✓ Upload registered. Task '{task}' is sealed in {ptr['BUCKET']}. No evaluation was started.")
    else:
        print(f"\n✓ Connected. Task '{task}' is sealed in {ptr['BUCKET']} and goes live on "
              "BioModelBench's sealed machine.")
    print("  Nothing runs on your side. To stop everything at any time, disable your key:\n"
          f"    gcloud kms keys versions disable 1 --key data --keyring {ptr['KEY'].split('/')[-3] if '/' in ptr['KEY'] else 'bmb'} --location {region} "
          f"--project {project}")


# --------------------------------------------------------- enclave side

def _no_dump() -> None:
    """Make this process non-dumpable: sandboxed code can't read its memory
    through /proc even if it shared a uid."""
    try:
        import ctypes
        ctypes.CDLL(None).prctl(4, 0, 0, 0, 0)   # PR_SET_DUMPABLE, 0
    except Exception:
        pass


def _is_tmpfs(path: Path) -> bool:
    path = path.resolve()
    best, fstype = "", ""
    try:
        mounts = Path("/proc/mounts").read_text()
    except OSError:
        return False
    for line in mounts.splitlines():
        _, mnt, fs, *_ = line.split()
        mnt = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), mnt)
        if path.is_relative_to(mnt) and len(mnt) >= len(best):
            best, fstype = mnt, fs
    return fstype == "tmpfs"


def _attested_credentials(env: dict):
    from google.auth import identity_pool
    audience = (f"//iam.googleapis.com/projects/{env['PROVIDER_PROJECT_NUMBER']}/locations/global/"
                f"workloadIdentityPools/{env['POOL']}/providers/{env['PROVIDER_ID']}")
    return identity_pool.Credentials.from_info({
        "type": "external_account", "audience": audience,
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": {"file": TOKEN},
    }).with_scopes(["https://www.googleapis.com/auth/cloud-platform"])


STATUS: dict = {}


def say(**kv) -> None:
    """The node's only output: fixed status fields, never data. Printed (visible
    only on the debug image, which can't open provider data) and kept in STATUS,
    which the node reports to the hub."""
    kv["at"] = round(time.time())
    STATUS[kv.get("step", "note")] = kv
    print("BMB " + json.dumps(kv), flush=True)


def _refusal_held(cfg) -> list[str] | None:
    """Return Enable's restored inventory without creating or migrating a store.

    Hello doubles as reconciliation: even an omitted inventory means 'nothing
    held'. Never turn an unreadable snapshot into an immediate mass requeue.
    This is not a lease: the launcher can still reclaim after node silence.
    """
    import sqlite3
    from . import enable_shared
    from .store import SCHEMA

    if not cfg.sealed or enable_shared.TASK not in cfg.tasks:
        return []
    boot = STATUS.get("unsealed")
    if (not isinstance(boot, dict) or boot.get("state_restored") is not True
            or boot.get("tasks") != sorted(cfg.tasks)):
        return None
    held = set()
    try:
        path = cfg.state_dir / "node.db"
        if not stat.S_ISDIR(cfg.state_dir.lstat().st_mode) or not stat.S_ISREG(path.lstat().st_mode):
            return None
        with contextlib.closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            db.execute("BEGIN")
            if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                return None
            # Compare the minimum schema without migrating the restored DB.
            # Legacy stores can lack appended split/kind/owner fields. Only
            # ordinary full tables with exactly the original keys are reliable.
            with contextlib.closing(sqlite3.connect(":memory:")) as reference:
                reference.executescript(SCHEMA)
                for table in ("submissions", "counters", "ladder"):
                    kind = db.execute("SELECT type FROM sqlite_master WHERE name=?", (table,)).fetchone()
                    query = f"PRAGMA table_info({table})"
                    expected = set(reference.execute(query))
                    actual = set(db.execute(query))
                    if kind != ("table",) or not expected <= actual or any(c[5] for c in actual - expected):
                        return None
            for sid, task, status, posted in db.execute("SELECT id, task, status, posted FROM submissions"):
                if (task not in cfg.tasks or not isinstance(sid, str) or not re.fullmatch(r"[\w-]{1,128}", sid)
                        or status not in ("queued", "running", "done") or posted not in (0, 1)
                        or (posted and status != "done")):
                    return None
                if not posted:
                    held.add(sid)
        # The single Enable worker stages a .part, replaces the descriptor,
        # then commits its SQLite reservation. Only the commit establishes a
        # held job. After restoring a VM there need not be any descriptors.
        single = set(cfg.tasks) == {enable_shared.TASK}
        queue = cfg.state_dir / "queue"
        try:
            mode = queue.lstat().st_mode
        except FileNotFoundError:
            return sorted(held)
        if not stat.S_ISDIR(mode):
            return None
        for job in queue.iterdir():
            if not stat.S_ISREG(job.lstat().st_mode):
                return None
            if single and re.fullmatch(r"[\w-]{1,128}\.part", job.name):
                continue
            if not re.fullmatch(r"[\w-]{1,128}\.json", job.name) or (single and job.stem not in held):
                return None  # orphan or disagreement: do not reconcile
            held.add(job.stem)
    except (OSError, sqlite3.Error, ValueError):
        return None
    return sorted(held)


def _report(cfg) -> None:
    """Send STATUS to the hub now (e.g. before refusing work and exiting)."""
    from .node import HubAPI, HubError
    held = _refusal_held(cfg)
    if held is None:
        return
    try:
        HubAPI(cfg.hub["url"], cfg.hub["secret"]).hello({}, False, held, STATUS)
    except (HubError, KeyError):
        pass


class SealedState:
    """The node's store (quotas, final counts, undelivered results), kept
    encrypted in the provider's bucket so a restart can't reset it. One object per
    node (a provider's bucket can serve several); a node first started before
    that falls back to the shared legacy object, so its counts carry over."""

    def __init__(self, bucket, kms, key: str, node_id: str | None = None):
        self.bucket, self.kms, self.key = bucket, kms, key
        self.dek = None
        self.name, self.aad = ((f"{PREFIX}/state-{node_id}.enc", f"state:{node_id}") if node_id
                               else (f"{PREFIX}/state.enc", "state"))

    def _dek(self) -> bytes:
        if self.dek is None:
            blob = self.bucket.blob(f"{PREFIX}/state.dek.enc")
            if blob.exists():
                self.dek = self.kms.decrypt(name=self.key, ciphertext=blob.download_as_bytes()).plaintext
            else:
                self.dek = os.urandom(32)
                blob.upload_from_string(self.kms.encrypt(name=self.key, plaintext=self.dek).ciphertext)
        return self.dek

    def load(self, db_path: Path) -> bool:
        for name, aad in ((self.name, self.aad), (f"{PREFIX}/state.enc", "state")):
            blob = self.bucket.blob(name)
            if blob.exists():
                db_path.write_bytes(decrypt(self._dek(), blob.download_as_bytes(), aad=aad))
                return True
        return False

    def save(self, store) -> None:
        with store.lock:
            raw = store.db.serialize()
        self.bucket.blob(self.name).upload_from_string(encrypt(self._dek(), raw, aad=self.aad))


def _lazy_unsealer(bucket, manifest, dek, root, data_dir, lazy_test, lock):
    from . import approval, sealed_shards

    task = manifest["task"]

    def load(cfg=None):
        with lock:
            if task not in lazy_test:
                return
            with tempfile.TemporaryDirectory(dir=root) as tmp:
                td, dd = Path(tmp) / "task", Path(tmp) / "data"
                hashes = sealed_shards.extract_splits(bucket, manifest, dek, ("test",), td, dd)
                source, target = dd / "inputs_test", data_dir / "inputs_test"
                _traversable(source)
                # Heartbeats can check approval during downloads. Only the verified
                # rename and lock refresh must appear as one change to approval.diff.
                with approval.config_lock:
                    if target.exists() or (cfg is not None and approval.diff(cfg)):
                        raise ValueError("sealed configuration changed before test unseal")
                    source.rename(target)
                    try:
                        approval.seed_hashes({data_dir / p.relative_to(dd): h for p, h in hashes.items()})
                        if cfg is not None:
                            approval.approve_test_split(cfg, task)
                    except BaseException:
                        target.rename(source)
                        raise
            del lazy_test[task]
            say(step="unsealed_test", task=task)
    return load


def unseal(env: dict, root: Path, *, node_id=None, lazy_test=None, extracted_hashes=None):
    """Return ({task: (task_dir, data_dir, node)}, bucket, kms)."""
    from google.cloud import kms as kms_mod, storage
    from . import sealed_shards
    from .sealed_stream import MAGIC

    creds = _attested_credentials(env)
    bucket_name = env["BUCKET"].removeprefix("gs://")
    bucket = storage.Client(project="-", credentials=creds).bucket(bucket_name)
    kms = kms_mod.KeyManagementServiceClient(credentials=creds)

    def unwrap(wrapped):
        return kms.decrypt(name=env["KEY"], ciphertext=wrapped).plaintext

    objects = {}
    for blob in bucket.list_blobs(prefix=f"{PREFIX}/"):
        sharded = blob.name.endswith(sealed_shards.MANIFEST_SUFFIX)
        suffix = sealed_shards.MANIFEST_SUFFIX if sharded else ".tar.enc"
        if not blob.name.endswith(suffix):
            continue
        task = blob.name[len(PREFIX) + 1:-len(suffix)]
        if not task or task in (".", "..") or Path(task).name != task or "\\" in task:
            raise ValueError("invalid sealed task object name")
        if sharded or task not in objects:
            objects[task] = (sharded, blob)

    tasks = {}
    lock = threading.Lock()
    for task, (sharded, blob) in objects.items():
        task_dir, data_dir = root / "tasks" / task, root / "private" / task
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            td, dd = Path(tmp) / "task", Path(tmp) / "data"
            hashes = {}
            if sharded:
                manifest, dek = sealed_shards.read_manifest(blob, task, unwrap)
                node = manifest["node"]
                if node_id is not None and node.get("node_id") != node_id:
                    continue
                deferred = lazy_test is not None and manifest["has_test_split"]
                splits = ("meta", "ans", "val") if lazy_test is not None else tuple(sealed_shards.SPLIT_PREFIXES)
                hashes = sealed_shards.extract_splits(bucket, manifest, dek, splits, td, dd)
            else:
                if blob.generation is None:
                    raise ValueError("cannot pin sealed object generation")
                with blob.open("rb", chunk_size=8 << 20, if_generation_match=blob.generation) as src:
                    prefix = src.read(len(MAGIC))
                    if prefix == MAGIC:
                        node = unpack_stream(src, task, unwrap, td, dd)
                    else:
                        wrapped = bucket.blob(f"{PREFIX}/{task}.dek.enc").download_as_bytes()
                        node = unpack(decrypt(unwrap(wrapped), prefix + src.read(), aad=task), td, dd)
                if node.get("task") != task:
                    raise ValueError("sealed task mismatch")

            task_dir.parent.mkdir(parents=True, exist_ok=True)
            data_dir.parent.mkdir(parents=True, exist_ok=True)
            td.rename(task_dir)
            try:
                dd.rename(data_dir)
            except BaseException:
                task_dir.rename(td)
                raise
            if extracted_hashes is not None:
                for p, h in hashes.items():
                    final = task_dir / p.relative_to(td) if p.is_relative_to(td) else data_dir / p.relative_to(dd)
                    extracted_hashes[final] = h
            if sharded and deferred:
                node = {**node, "has_test_split": True}
                lazy_test[task] = _lazy_unsealer(bucket, manifest, dek, root, data_dir, lazy_test, lock)
            tasks[task] = (task_dir, data_dir, node)
    return tasks, bucket, kms


def for_node(tasks: dict, node_id: str | None) -> dict:
    """The tasks this VM serves. One provider's bucket can hold tasks of several
    nodes (e.g. connected from two machines); the hub launches one VM per node
    and names it in BMB_NODE_ID. Without it, all tasks must agree."""
    if node_id:
        mine = {t: v for t, v in tasks.items() if v[2].get("node_id") == node_id}
        if len(mine) < len(tasks):
            say(step="skipped", reason="tasks of another sealed node",
                tasks=sorted(set(tasks) - set(mine)))
        return mine
    if len({v[2].get("node_id") for v in tasks.values()}) > 1:
        raise ValueError("sealed tasks disagree about the node identity")
    return tasks


def write_config(root: Path, tasks: dict, image: str, blob_dir: Path) -> Path:
    nodes = {(n["hub"], n["node_id"], n["secret"]) for _, _, n in tasks.values()}
    if len(nodes) != 1:
        raise ValueError("sealed tasks disagree about the node identity")
    hub, node_id, secret = nodes.pop()
    raw = {"node_name": "sealed", "state_dir": str(root / "state"), "blob_dir": str(blob_dir),
           "sandbox": {"backend": "bwrap", "image": image}, "retain_bundles": False,
           "hub": {"url": hub, "node_id": node_id, "secret": secret}, "tasks": {}}
    for task, (task_dir, data_dir, node) in tasks.items():
        t = {"dir": str(task_dir), "answers": str(data_dir / "answers.parquet"),
             "package_version": node.get("package_version", 1)}
        val = data_dir / ("inputs_validation" if (data_dir / "inputs_validation").exists() else "inputs")
        t.update(inputs=str(val / "samples.parquet"), inputs_dir=str(val))
        if (data_dir / "inputs_test").exists() or node.get("has_test_split"):
            t["test_inputs_dir"] = str(data_dir / "inputs_test")
        if (data_dir / "answers_files").exists():
            t["answers_dir"] = str(data_dir / "answers_files")
        raw["tasks"][task] = t
    path = root / "config.yaml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    os.chmod(path, 0o600)
    return path


def _traversable(root: Path) -> None:
    """The sandbox user binds mounted files by path: let it traverse (not list)
    the folders above them. File contents stay root-only until a stage grants them."""
    for d in [root, *[p for p in root.rglob("*") if p.is_dir()]]:
        os.chmod(d, 0o711)


def synthetic_tasks(root: Path) -> dict:
    """A made-up task (random data) for checking the sandbox on this machine
    before any provider's data is involved. Its finals use the GPU if there is one."""
    import numpy as np
    import pandas as pd
    from .contract import Contract
    from .sandbox import gpus_here
    from .scaffold import synth_inputs, write_task
    task_dir = write_task("sealed_selftest", root / "tasks",
                          [("id", "string", False), ("sequence", "string", False)],
                          [("id", "string", False), ("value", "float", False)],
                          ["id"], "regression", "value")
    text = (task_dir / "contract.yaml").read_text()
    text += "split: {validation_fraction: 0.5, final_evaluations: 3}\n"
    if gpus_here():
        text += "final_limits: {gpus: 1}\n"
    (task_dir / "contract.yaml").write_text(text)
    df = synth_inputs(Contract.load(task_dir / "contract.yaml"), 200)
    data_dir = root / "private" / "sealed_selftest"
    for name, part in (("inputs_validation", df.iloc[:100]), ("inputs_test", df.iloc[100:])):
        (data_dir / name).mkdir(parents=True, exist_ok=True)
        part.to_parquet(data_dir / name / "samples.parquet", index=False)
    pd.DataFrame({"id": df["id"], "value": np.random.default_rng(0).normal(size=len(df))}).to_parquet(
        data_dir / "answers.parquet", index=False)
    node = {"hub": "http://unused.invalid", "node_id": "selftest", "secret": "selftest",
            "task": "sealed_selftest"}
    return {"sealed_selftest": (task_dir, data_dir, node)}


def _gpu_diag() -> None:
    """Why CUDA isn't usable inside the sandbox (synthetic self-test only)."""
    from .contract import Limits
    from .sandbox import SANDBOX_UID, BwrapSandbox
    code = ("import os, ctypes, glob\n"
            "print('uid', os.getuid(), 'ld', os.environ.get('LD_LIBRARY_PATH'))\n"
            "print('libcuda', glob.glob('/usr/local/nvidia/lib64/libcuda.so*')[:3])\n"
            "print('proc', os.path.exists('/proc/driver/nvidia/version'))\n"
            "try:\n c = ctypes.CDLL('libcuda.so.1'); n = ctypes.c_int()\n"
            " print('cuInit', c.cuInit(0), 'cuDeviceGetCount', c.cuDeviceGetCount(ctypes.byref(n)), n.value)\n"
            "except Exception as e: print('libcuda error', e)\n"
            "import torch\n"
            "try: torch.cuda.init(); print('torch ok', torch.cuda.device_count())\n"
            "except Exception as e: print('torch error', e)\n")
    for label, as_sandbox in (("sandbox", True), ("node", False)):
        cmd = (BwrapSandbox().cmd(entry="predict", mounts=[], env={}, limits=Limits(), gpus=1)[:-3]
               + ["python3", "-c", code]) if as_sandbox else ["python3", "-c", code]

        def drop():
            os.setgroups([])
            os.setgid(SANDBOX_UID)
            os.setuid(SANDBOX_UID)
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120,
                           preexec_fn=drop if as_sandbox else None)
        print(f"BMB-DIAG gpu[{label}] rc={r.returncode}: "
              + (r.stdout + r.stderr)[-1500:].replace("\n", " | "), flush=True)


def cmd_confidential_node(args) -> None:
    from . import approval
    from .cli import _selftest
    from .config import Config
    from .node import HubError, Worker

    _no_dump()
    env = dict(os.environ)
    root = Path(env.get("BMB_ROOT", "/run/tmp/bmb"))
    root.mkdir(parents=True, exist_ok=True)
    if not _is_tmpfs(root):
        say(step="refused", reason="decrypted data would land on disk; BMB_ROOT must be tmpfs")
        sys.exit(2)
    os.chmod(root, 0o711)
    selftest_only = "BUCKET" not in env
    lazy_test, extracted_hashes = {}, {}
    if selftest_only:
        tasks, bucket, kms = synthetic_tasks(root), None, None
    else:
        tasks, bucket, kms = unseal(env, root, node_id=env.get("BMB_NODE_ID"),
                                    lazy_test=lazy_test, extracted_hashes=extracted_hashes)
        tasks = for_node(tasks, env.get("BMB_NODE_ID"))
    if not tasks:
        say(step="idle", reason="no sealed tasks in the provider's bucket")
        return
    blob_dir = Path(env.get("BMB_BLOB_DIR", "/var/bmb/blobs"))   # agents' model files: disk is fine
    cfg_path = write_config(root, tasks, env.get("BMB_IMAGE", "confidential"), blob_dir)
    (root / "state").mkdir(exist_ok=True)
    sealed = None if selftest_only else SealedState(bucket, kms, env["KEY"], env.get("BMB_NODE_ID"))
    restored = bool(sealed and sealed.load(root / "state" / "node.db"))
    _traversable(root)
    cfg = Config.load(cfg_path)
    say(step="unsealed", tasks=sorted(tasks), state_restored=restored)

    approval.seed_hashes(extracted_hashes)
    extracted_hashes.clear()
    approval.approve(cfg)   # the provider approved by sealing this exact package
    for task in sorted(cfg.tasks):
        try:
            failures: list[str] = []
            failed = _selftest(cfg, task, verbose=True, failures=failures)   # prints attack names and PASS/FAIL only
        except Exception as e:
            # Production nodes have no logs: tell the hub what stopped us (the error's
            # type only; its message could quote the provider's data).
            say(step="refused", reason=f"self-test error on {task}: {type(e).__name__}")
            if not selftest_only:
                _report(cfg)
            raise
        # Which attacks failed (fixed names and outcome codes): production nodes have no logs.
        say(step="selftest", task=task, failed=failed, **({"attacks": failures} if failed else {}))
        if failed and selftest_only:
            # Synthetic data only: safe to show why (never done with a provider's data).
            devs = subprocess.run("ls -l /dev/nvidia* /dev/nvidia-caps 2>&1 | head", shell=True,
                                  capture_output=True, text=True).stdout
            print("BMB-DIAG devices: " + devs.replace("\n", " | "), flush=True)
            _gpu_diag()
            for log in sorted((root / "state" / "runs").glob("*/predict.log")):
                tail = [ln for ln in log.read_text().splitlines() if ln.strip()][-6:]
                print(f"BMB-DIAG {log.parent.name}: " + " | ".join(tail)[-1500:], flush=True)
        if failed:
            say(step="refused", reason="security self-test failed; not taking work")
            if not selftest_only:
                _report(cfg)
            sys.exit(3)
    if selftest_only:
        say(step="exit", reason="self-test only (no provider configured)")
        return

    def prepare_split(task, split):
        if split == "test" and (load := lazy_test.get(task)):
            load(cfg)

    worker = Worker(cfg, prepare_split=prepare_split)
    worker.status = STATUS
    if cfg.validation_gpu_checked and not worker._validation_gpu_ready():
        # The device failed between self-test and recovery. Preserve admissions
        # and let step() drain completed receipts without starting any work.
        say(step="refused", reason="validation GPU unavailable; recovery deferred")
    else:
        lost = worker.drop_lost_jobs()     # interrupted by a VM replacement: the hub re-runs them
        n = worker.store.requeue_running()
        say(step="running", requeued=n, lost_on_restart=lost)
    idle_since = time.time()
    while True:
        try:
            busy = worker.step()
        except HubError:
            busy = False
        if busy:
            sealed.save(worker.store)
            idle_since = time.time()
        elif not worker._jobs and time.time() - idle_since > IDLE_EXIT_S:   # jobs run in threads
            sealed.save(worker.store)
            say(step="exit", reason="idle")
            return
        else:
            time.sleep(5)


def add_parsers(sub) -> None:
    p = sub.add_parser("connect-confidential", allow_abbrev=False,
                       help="seal a task's data for BioModelBench's sealed machine (no node to run)")
    p.add_argument("code", help="the code from BioModelBench's email")
    p.add_argument("--data", required=True, help="your data file or folder")
    p.add_argument("--atlas-mapping", help="convert an approved native Atlas directory locally using its panel and split CSV")
    p.add_argument("--project", help="your Google Cloud project id (remembered)")
    p.add_argument("--require-streaming", action="store_true", help="refuse the older single-call upload")
    p.add_argument("--expect-contract-sha256", help="refuse an unexpected task revision before preparing data")
    p.add_argument("--expect-image-digest", help="require the verified worker image digest before any approval")
    p.add_argument("--auto-update", action="store_true",
                   help="also let later releases BioModelBench signs with its release key open your data, "
                        "with no new approval (default: only the exact version you approve)")
    p.add_argument("--pin-version", action="store_true", help=argparse.SUPPRESS)   # the default since 2026-12
    p.add_argument("--region", help=f"where your key and encrypted data are kept (default "
                                    f"{LOCATION}; remembered)")
    p.add_argument("--dir", default=os.environ.get("BMB_CONFIDENTIAL_DIR", "~/bmb-confidential"))
    p.add_argument("--hub")
    p.add_argument("--yes", action="store_true", help=argparse.SUPPRESS)
    p.set_defaults(fn=cmd_connect_confidential)
    p = sub.add_parser("confidential-node", help=argparse.SUPPRESS)   # the sealed VM's entrypoint
    p.set_defaults(fn=cmd_confidential_node)
