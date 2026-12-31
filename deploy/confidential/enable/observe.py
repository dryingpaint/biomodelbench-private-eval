#!/usr/bin/env python3
"""Optional Enable administrator metadata helper. Requires sibling approve.py.

By default it does nothing. Only an authorized provider administrator, using
their own trusted gcloud installation and existing permissions, may opt in.
No object bodies, export files, tokens, logs or IAM policies are requested.
Reads only fixed provider/bucket metadata; writes observed.json locally once.

Before each step in approve.py --instructions, archive the preceding local
observed.json securely. In a private directory run:
  python3 -I observe.py --owner-read-only --confirm-reviewed REVIEW_SHA256 --seed-sha256 SEED_SHA256
After a successful create also supply:
  --uploaded-generation N --uploaded-sha256 READBACK_SHA256
Only after the approved IAM edit include:
  --after-condition

SHA256 inputs come from independent owner checks, NOT from the proposed files.
Do not use this helper without authorization or with untrusted CLI overrides.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import types

# Avoid both import-path substitution and a stale local bytecode cache. A
# planner change requires an explicit re-review of this owner-only helper.
APPROVE_SHA256 = "af83d5d099ed1083dc08702af2a0e0dd76fb65da9829e07d63fe8605dc4e778b"


def load_planner(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("planner missing")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags | getattr(os, "O_BINARY", 0)), "rb") as f:
        source = f.read(65536)
    if hashlib.sha256(source).hexdigest() != APPROVE_SHA256:
        raise ValueError("unreviewed planner")
    module = types.ModuleType("enable_admin")
    module.__file__ = str(path)
    exec(compile(source, str(path), "exec"), module.__dict__)
    return module


try:
    kit = load_planner(Path(__file__).with_name("approve.py"))
except (OSError, ValueError):
    raise SystemExit("STOP: reviewed sibling approve.py missing or changed") from None

OUT = "observed.json"
BASE = "gs://" + kit.BUCKET
IAM = ("iam", "workload-identity-pools")
OBJECTS = ("storage", "objects")


def metadata(*words, fields):
    """No command, resource, credential, URI or projection comes from arguments."""
    cmd = ["gcloud", *words, "--quiet", "--verbosity=error", "--project=" + kit.PROJECT,
           "--format=json(" + fields + ")"]
    result = subprocess.run(cmd, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, timeout=30)
    kit.require(result.returncode == 0 and 0 < len(result.stdout) <= 65536,
                "missing or inconclusive metadata; do not infer absence")
    return json.loads(result.stdout.decode("utf-8"), object_pairs_hook=kit.unique,
                      parse_constant=lambda _: kit.require(False, "invalid metadata"))


def decimal(value):
    # Some CLI serializers project JSON API int64 values as integers. Never
    # pass them through floats, or coerce strings that are not canonical.
    if type(value) is int:
        value = str(value)
    kit.require(kit.generation(value), "invalid numeric metadata")
    return value


def object_info(name, more=""):
    row = metadata(*OBJECTS, "describe", BASE + "/" + name, "--raw",
                   fields="bucket,name,generation" + more)
    kit.require(row["name"] == name and row["bucket"] == kit.BUCKET, "wrong object")
    row["generation"] = decimal(row["generation"])
    return row


def observe(c, raw, args, stage):
    o = {"checked_at": int(time.time()), "project": kit.PROJECT}
    o["pool"] = metadata(*IAM, "describe", kit.RING, "--location=global",
                         fields="name,state,disabled")
    o["providers"] = metadata(
        *IAM, "providers", "list", "--workload-identity-pool=" + kit.RING,
        "--location=global", "--show-deleted", "--limit=2",
        fields="name,state,disabled,actorProviders,attributeMapping,attributeCondition,oidc",
    )
    kit.require(type(o["providers"]) is list and len(o["providers"]) == 1,
                "expected exactly one provider")
    b = metadata("storage", "buckets", "describe", BASE, "--raw",
                 fields="name,projectNumber,versioning,iamConfiguration")
    access = b["iamConfiguration"]
    o["bucket"] = {"name": b["name"], "projectNumber": decimal(b["projectNumber"]),
                   "versioning": {"enabled": b["versioning"]["enabled"]},
                   "iamConfiguration": {
                       "publicAccessPrevention": access["publicAccessPrevention"],
                       "uniformBucketLevelAccess": {
                           "enabled": access["uniformBucketLevelAccess"]["enabled"]}}}
    kit.check_identity(o, c["digest"] if stage == "verify" else kit.OLD)

    # objects list (not ls/stat) includes noncurrent versions. The flat wildcard
    # also catches objects under the new ledger prefix; never read their bodies.
    search = (*OBJECTS, "list", BASE + "/bmb/enable-pool-**", "--raw", "--exhaustive", "--limit=2")
    fields = "bucket,name,generation"
    archive = metadata(*search, "--soft-deleted", fields=fields)
    versions = metadata(*search, fields=fields)
    kit.require(archive == [] and type(versions) is list, "ambiguous or deleted pool history")
    o["ledger_versions"] = []
    o["versions"] = []
    if stage == "upload":
        kit.require(not versions, "prior carrier or pool ledger exists")
    else:
        kit.require(len(versions) == 1 and versions[0]["bucket"] == kit.BUCKET
                    and versions[0]["name"] == kit.OBJECT
                    and decimal(versions[0]["generation"]) == args.uploaded_generation,
                    "ambiguous carrier or pool history")
        obj = object_info(kit.OBJECT, ",metageneration,metadata,timeCreated,size,md5Hash,contentEncoding")
        md5 = base64.b64encode(hashlib.md5(raw, usedforsecurity=False).digest()).decode()
        kit.require(obj.pop("md5Hash") == md5 and decimal(obj.pop("size")) == str(len(raw))
                    and "contentEncoding" not in obj, "unexpected carrier representation")
        obj["metageneration"] = decimal(obj["metageneration"])
        # Some gcloud releases render GCS UTC instants as a numeric UTC
        # offset even with --raw. Keep every digit and the original instant.
        # Do not parse or convert any other offset or infer a missing zone.
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                        r"(?:\.[0-9]{1,6})?\+00:00", obj["timeCreated"]):
            obj["timeCreated"] = obj["timeCreated"].removesuffix("+00:00") + "Z"
        obj["sha256"] = args.uploaded_sha256
        o["versions"].append(obj)
    o["shards"] = object_info(kit.SHARDS)
    o["wrapped"] = object_info(kit.WRAPPED)
    o["state"] = object_info(kit.SEED)
    o["state"]["sha256"] = args.seed_sha256
    return o


def collect(args):
    kit.require(args.owner_read_only and not os.path.lexists(OUT),
                "explicit owner consent and a fresh local observed.json path required")
    raw, c = kit.inspect_manifest(kit.FILE)
    review = kit.check_review(raw, c, args.confirm_reviewed, int(time.time()))
    kit.require(args.seed_sha256 == c["seed_sha256"], "independent frozen ciphertext hash required")
    stage = "upload"
    if args.uploaded_generation is not None or args.uploaded_sha256 is not None or args.after_condition:
        kit.require(kit.generation(args.uploaded_generation) and args.uploaded_sha256 == kit.sha(raw),
                    "confirmed creation generation and independent readback required")
        stage = "verify" if args.after_condition else "condition"
    o = observe(c, raw, args, stage)
    now = int(time.time())
    kit.require(kit.inspect_manifest(kit.FILE)[0] == raw
                and kit.check_review(raw, c, args.confirm_reviewed, now) == review,
                "release changed; stop")
    kit.check_observations(o, review, c, stage, args.uploaded_generation, int(time.time()))
    data = kit.canonical(o)
    kit.require(len(data) <= 16384, "unexpected metadata length")
    with os.fdopen(os.open(OUT, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def main(argv=None):
    parser = kit.Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                        allow_abbrev=False)
    parser.add_argument("--owner-read-only", action="store_true", required=True)
    parser.add_argument("--confirm-reviewed", required=True)
    parser.add_argument("--seed-sha256", required=True)
    parser.add_argument("--uploaded-generation")
    parser.add_argument("--uploaded-sha256")
    parser.add_argument("--after-condition", action="store_true")
    try:
        argv = list(sys.argv[1:] if argv is None else argv)
        options = [a.split("=", 1)[0] for a in argv if a.startswith("--")]
        kit.require(len(options) == len(set(options)), "ambiguous options")
        collect(parser.parse_args(argv))
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError, IndexError,
            OverflowError, RecursionError):
        print("STOP: missing authority, incomplete or changed evidence, or existing output. "
              "Do not proceed. See --help.", file=sys.stderr)
        return 2
    print("Matched metadata saved locally as observed.json. No approval or cloud changes.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
