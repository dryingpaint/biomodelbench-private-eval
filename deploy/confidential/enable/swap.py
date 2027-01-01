#!/usr/bin/env python3
"""One interactive, create-only owner switch for the reviewed Enable v7 build.

Only the integrity-pinned start.py may call this library in an approved window.
No standalone action. No credential exchange, dataset transfer, Hub command, VM
operation, recovery or retry. See the handoff protocol before use.
"""
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import types

SOURCE = "ad0b6ae7c88a56b55a466f44d3130f17354aa13e"
DIGEST = "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc"
PROOF = "bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492"
OBSERVER = "ce044d1f1c07a7d4e3f63c4d293a31966717752e98a5d577e58954f2eb7d9aea"
STARTED = "swap-started.json"
CREATED = "swap-created.json"
DONE = "swap-completion.json"


def require(ok):
    if not ok:
        raise ValueError("inconclusive swap evidence")


def load_observer():
    """Execute only pinned source bytes, never an import from the kit directory."""
    path = Path(__file__).with_name("observe.py")
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size <= 65536)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as src:
        require(os.path.samestat(st, os.fstat(src.fileno())))
        data = src.read(65537)
    require(hashlib.sha256(data).hexdigest() == OBSERVER)
    obs = types.ModuleType("reviewed_observer")
    obs.__file__ = str(path)
    exec(compile(data, str(path), "exec"), obs.__dict__)
    return obs


def private_directory(*, fresh=True):
    folder = Path.cwd()
    st = folder.stat()
    require(st.st_uid == os.geteuid() and not st.st_mode & 0o077)
    require(Path(__file__).absolute().parent == folder and not Path(__file__).is_symlink())
    if fresh:
        require(all(not os.path.lexists(f) for f in (STARTED, CREATED, DONE)))


def owner_cli():
    # A trusted, existing operator configuration is required. Do not accept
    # endpoint/credential overrides or execute a program shipped in the kit.
    require(not any(k.startswith("CLOUDSDK_")
                    or k in ("GOOGLE_APPLICATION_CREDENTIALS", "PYTHONPATH", "PYTHONHOME")
                    for k in os.environ))
    cli = shutil.which("gcloud")
    require(cli and os.path.isabs(cli)
            and not Path(cli).resolve().is_relative_to(Path.cwd())
            and not Path(cli).absolute().is_relative_to(Path.cwd()))
    return cli


def principal(cli, kit):
    # Project is fixed on every operation. Query only these settings; do not
    # dump a configuration, token, credential, identity file or account list.
    fields = ("core.account,core.universe_domain,auth.impersonate_service_account,"
              "auth.access_token_file,auth.credential_file_override,auth.disable_ssl_validation,"
              "auth.disable_credentials,auth.authorization_token_file,auth.authority_selector,"
              "auth.auth_host,auth.token_host,auth.mtls_token_host,"
              "core.disable_ssl_validation,api_endpoint_overrides.storage,"
              "api_endpoint_overrides.iam,api_endpoint_overrides.iamcredentials,"
              "api_endpoint_overrides.sts")
    require(owner_cli() == cli)
    result = subprocess.run([cli, "config", "list", "--quiet", "--verbosity=error",
                             "--format=json(" + fields + ")"], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=15)
    require(result.returncode == 0 and 0 < len(result.stdout) <= 4096)
    data = json.loads(result.stdout.decode(), object_pairs_hook=kit.unique)
    core = data["core"]
    account = core["account"]
    require(data.keys() == {"core"} and core.keys() <= {"account", "universe_domain"}
            and core.get("universe_domain", "googleapis.com") == "googleapis.com"
            and re.fullmatch(r"[a-zA-Z0-9._%+-]{1,100}@[a-zA-Z0-9.-]{1,190}", account)
            and not account.lower().endswith(".gserviceaccount.com"))
    return account


def bind_metadata(obs, cli, account):
    # The pinned read-only helper normally resolves gcloud via PATH. Bind its
    # subprocess namespace, not Python's global module, to the reviewed CLI.
    def invoke(cmd, **kwargs):
        require(cmd[0] == "gcloud" and owner_cli() == cli)
        return subprocess.run([cli, *cmd[1:], "--account=" + account], **kwargs)

    obs.subprocess = types.SimpleNamespace(
        run=invoke, DEVNULL=subprocess.DEVNULL, PIPE=subprocess.PIPE)


def save(path, raw):
    """Exclusive durable checkpoint. Never replace, clear or infer a resume."""
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    sync_folder(Path(path).parent)


def sync_folder(folder):
    d = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(d)
    finally:
        os.close(d)


def command(cli, account, project, *args, create=False):
    require(owner_cli() == cli)
    opts = ["--quiet", "--verbosity=info" if create else "--verbosity=error",
            "--account=" + account, "--project=" + project]
    result = subprocess.run([cli, *args, *opts], stdin=subprocess.DEVNULL, timeout=60,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    require(result.returncode == 0)
    if not create:
        return result.stdout
    # gcloud prints the generation to the status channel. No inference from
    # a later list or object body on an ambiguous/lost upload response.
    output = result.stderr + b"\n" + result.stdout
    require(len(output) <= 65536 and output.count(b"Created:") == 1)
    lines = [v for v in output.splitlines() if v.startswith(b"Created: ")]
    require(len(lines) == 1)
    return lines[0].removeprefix(b"Created: ").decode("ascii")


def create(cli, account, kit, uri, raw, r, before_write):
    pins = "v7-generation={},wrapped-generation={}".format(
        r["v7_generation"], r["wrapped_generation"])
    checksum = base64.b64encode(hashlib.md5(raw, usedforsecurity=False).digest()).decode()
    # Never let the CLI reopen a mutable path from the incoming release packet.
    with tempfile.TemporaryDirectory(dir=".", prefix=".upload-") as tmp:
        path = Path(tmp) / kit.FILE
        save(path, raw)
        require(kit.regular(path, 1024) == raw)
        before_write()
        receipt = command(cli, account, kit.PROJECT, "storage", "cp", str(path), uri,
                          "--if-generation-match=0", "--print-created-message",
                          "--content-md5=" + checksum, "--custom-metadata=" + pins, create=True)
    gen = receipt.removeprefix(uri + "#")
    require(receipt == uri + "#" + gen and kit.generation(gen))
    return gen


def current_provider(obs, expected):
    kit = obs.kit
    rows = obs.metadata(*obs.IAM, "providers", "list", "--workload-identity-pool=" + kit.RING,
                        "--location=global", "--show-deleted", "--limit=2",
                        fields="name,state,disabled,actorProviders,attributeMapping,attributeCondition,oidc")
    require(kit.canonical(rows) == kit.canonical(expected))


def update_provider(cli, account, obs, current):
    """Request one digest edit. Poll only its own read-only operation resource."""
    kit = obs.kit
    provider = kit.POOL + "/providers/attestation"
    start = provider + "/operations/"
    flags = ("--location=global", "--workload-identity-pool=" + kit.RING,
             "--format=json(name,done,error,response.name,response.@type)")
    data = command(cli, account, kit.PROJECT, *obs.IAM, "providers", "update-oidc", "attestation",
                   "--attribute-condition=" + kit.condition(DIGEST), *flags)
    name = None
    for attempt in range(11):
        current()
        require(0 < len(data) <= 4096)
        op = json.loads(data.decode(), object_pairs_hook=kit.unique)
        require(type(op) is dict and op.keys() <= {"name", "done", "response"}
                and type(op.get("name")) is str and op["name"].startswith(start))
        operation = op["name"][len(start):]
        require(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_-]{0,255}", operation)
                and (name is None or name == op["name"]))
        name = op["name"]
        if op.get("done") is True:
            require(op.get("response") in (
                {"name": provider},
                {"name": provider, "@type": "type.googleapis.com/google.iam.v1.WorkloadIdentityPoolProvider"},
                {"@type": "type.googleapis.com/google.protobuf.Empty"},
            ))
            return
        require(op.get("done", False) is False and "response" not in op and attempt < 10)
        time.sleep(2)
        current()
        data = command(cli, account, kit.PROJECT, *obs.IAM, "providers", "operations", "describe",
                       operation, "--provider=attestation", *flags)


def switch(obs, *, guard, confirm):
    kit = obs.kit
    require(callable(guard) and callable(confirm))
    guard()
    private_directory()
    cli = owner_cli()
    raw, cfg = kit.inspect_manifest(kit.FILE)
    require(cfg["slots"] == 5 and cfg["source"] == SOURCE and cfg["digest"] == DIGEST
            and "0" * 32 not in [cfg["generation"], *cfg["boots"]]
            and cfg["generation"] not in cfg["boots"] and cfg["seed_sha256"] != "0" * 64)
    uri = obs.BASE + "/" + kit.OBJECT
    print("Only for the authorized Enable administrator, during the agreed freeze.")
    print("Use independently verified values, not values copied from the download.")
    review_hash = input("Review SHA-256: ")
    seed = input("Frozen seed SHA-256: ")
    require(seed == cfg["seed_sha256"])
    review = kit.check_review(raw, cfg, review_hash, int(time.time()))
    require(review["provenance_sha256"] == PROOF)
    account = principal(cli, kit)
    bind_metadata(obs, cli, account)
    print("Confirm this is your authorized Google account:", account)
    print(f"Create only {uri} ({len(raw)} bytes), then replace only the allowed image.")
    print(f"Project: {kit.PROJECT}   Pool: {kit.RING}   Provider: attestation")
    print(f"From: {kit.OLD}\nTo:   {DIGEST}\nBuild: {SOURCE}")
    print("Five validation workers. No dataset upload. This changes which build may use the data.")
    print("Confirm the independent approvals, trusted CLI, exclusive freeze, retired old")
    print("workers and armed BMB operator. The switch cannot be undone by rerunning.")
    guard()
    require(confirm() is True)
    guard()
    start = time.monotonic()
    initial = int(time.time())
    require(initial >= review["issued_at"] and review["expires_at"] - initial >= 180)

    def current(margin=0):
        private_directory(fresh=False)
        now = int(time.time())
        require(abs((now - initial) - (time.monotonic() - start)) < 3
                and initial <= now < min(review["expires_at"], review["issued_at"] + 900) - margin
                and owner_cli() == cli)
        return now

    def unchanged():
        require(kit.regular(kit.FILE, 1024) == raw
                and kit.sha(kit.regular("review.json", 16384)) == review_hash
                and all(kit.sha(kit.regular(k + ".json", limit)) == review[k + "_sha256"]
                        for k, limit in (("retirement", 16384), ("readiness", 16384),
                                         ("provenance", 16 * 1024 * 1024))))

    def check(stage, gen=None):
        current()
        unchanged()
        require(principal(cli, kit) == account)
        verified = None
        if gen is not None:
            data = command(cli, account, kit.PROJECT, "storage", "cat", uri + "#" + gen)
            require(data == raw)
            verified = kit.sha(data)
        args = types.SimpleNamespace(seed_sha256=seed, uploaded_generation=gen,
                                     uploaded_sha256=verified)
        o = obs.observe(cfg, raw, args, stage)
        require(kit.inspect_manifest(kit.FILE)[0] == raw
                and kit.check_review(raw, cfg, review_hash, current()) == review)
        kit.check_observations(o, review, cfg, stage, gen, current())
        return o["providers"]

    initial_provider = check("upload")
    private_directory()
    current(120)
    marker = kit.canonical({"review_sha256": review_hash, "generation": cfg["generation"]})
    save(STARTED, marker)

    def before_create():
        require(principal(cli, kit) == account)
        current_provider(obs, initial_provider)
        require(principal(cli, kit) == account)
        unchanged()
        require(kit.regular(STARTED, 1024) == marker
                and not os.path.lexists(CREATED) and not os.path.lexists(DONE))
        guard()
        current(120)

    gen = create(cli, account, kit, uri, raw, review, before_create)
    created = kit.canonical({"object_generation": gen, "review_sha256": review_hash})
    save(CREATED, created)

    def checkpoints():
        unchanged()
        require(kit.regular(STARTED, 1024) == marker and kit.regular(CREATED, 1024) == created
                and not os.path.lexists(DONE))

    # The creation time can be fractional, while the observer uses whole UTC
    # seconds. Start the next read in the next second; never round a future time.
    time.sleep(1.01)
    before = check("condition", gen)
    require(before[0]["attributeCondition"] == kit.condition(kit.OLD))
    # No IAM compare-and-swap exists. Keep the exclusive provider freeze in
    # force, read the sole old provider again immediately before the one edit.
    require(principal(cli, kit) == account)
    current_provider(obs, before)
    require(principal(cli, kit) == account)
    checkpoints()
    guard()
    current(60)
    update_provider(cli, account, obs, current)
    after = check("verify", gen)
    require(principal(cli, kit) == account)
    current_provider(obs, after)
    require(principal(cli, kit) == account)
    checkpoints()
    guard()
    receipt = kit.canonical(dict(schema="enable-owner-swap/v1", generation=cfg["generation"],
                                 hub_fingerprint=review["hub_fingerprint"],
                                 manifest_sha256=kit.sha(raw), review_sha256=review_hash,
                                 image_digest=DIGEST, object_generation=gen, verified_at=current()))
    # Expose only complete bytes to the operator's authenticated receipt relay.
    # Hard-linking a staged file is atomic and refuses an existing destination.
    with tempfile.TemporaryDirectory(dir=".", prefix=".receipt-") as tmp:
        staged = Path(tmp) / DONE
        save(staged, receipt)
        require(kit.regular(staged, 1024) == receipt)
        checkpoints()
        guard()
        current()
        os.link(staged, DONE)
    sync_folder(".")
    require(kit.regular(DONE, 1024) == receipt)
    print("Enable change verified. Keep the freeze until BMB confirms all five workers.")
    print("Completion SHA-256:", kit.sha(receipt))


def main(argv):
    print(__doc__)
    return 0 if argv in ([], ["--help"]) else 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
