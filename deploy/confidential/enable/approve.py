#!/usr/bin/env python3
"""Offline review only. No cloud connections, credential access or apply mode.

Run from a private directory containing the exact enable-pool-v1.json:
  python3 -I approve.py
  python3 -I approve.py --instructions

Only the Enable administrator, under an exclusive change freeze, may use:
  python3 -I approve.py --plan-upload --confirm-reviewed REVIEW_SHA256
  python3 -I approve.py --plan-condition --uploaded-generation N --confirm-reviewed REVIEW_SHA256
  python3 -I approve.py --verify --uploaded-generation N --confirm-reviewed REVIEW_SHA256

Each plan prints ONE proposed command; inspect it first. Do not pipe output to
a shell. A local match does not prove the observations, authorize a launch or
authenticate the operator. No manual change if an exclusive freeze, independent
review, exact observations or the successful create receipt are unavailable.
"""
import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import time

# Deliberately self-contained. Cross-checked against enable_shared, confidential
# and enable_pool_config in tests/test_enable_partner.py.
PROJECT = "enable-biomodelbench"
NUMBER = "599875669868"
RING = "bmb-s-84532079b7f86fc5"
POOL = f"projects/{NUMBER}/locations/global/workloadIdentityPools/{RING}"
BUCKET = f"{PROJECT}-{RING}"
SEED = "bmb/state-node_0fa3c7695885.enc"
WRAPPED = "bmb/state.dek.enc"
SHARDS = "bmb/he_cell_protein_v1.v3.manifest.enc"
FILE = "enable-pool-v1.json"
OBJECT = f"bmb/{FILE}"
OLD = "sha256:34b18861fe731d994b4efc88ea82040154ce7209674bb9e7701785ce52e8d518"
OLD_SOURCE = "fe5ea8c61cfa79d6bbb6813c4ec3c72bb59ad2c8"
V7 = "daea50597cb964184d67bcb9dc2063b859ea5ca3e3df5cbf6fa7d7b6231f6b86"
IMAGE = "us-central1-docker.pkg.dev/biomodelbench/bmb/sealed-node@"
REPO = "https://github.com/dryingpaint/biomodelbench-private-eval@"
ACCOUNT = "bmb-cs-workload@biomodelbench.iam.gserviceaccount.com"
VERIFIER_SHA256 = "d518db6f6047eb457330ff68a6c0cbb585fd565de865efe6c329048af3704a0e"


class Refusal(ValueError):
    """Only fixed diagnostic strings, never caller values."""


def require(ok, reason):
    if not ok:
        raise Refusal(reason)


def condition(digest):
    require(matches(digest, r"sha256:[0-9a-f]{64}"), "invalid digest")
    return (
        "assertion.swname == 'CONFIDENTIAL_SPACE' && "
        "('STABLE' in assertion.submods.confidential_space.support_attributes || "
        "'EXPERIMENTAL' in assertion.submods.confidential_space.support_attributes) "
        "&& assertion.submods.nvidia_gpu.cc_mode == 'ON' "
        "&& assertion.dbgstat == 'disabled-since-boot' "
        f"&& assertion.submods.container.image_digest == '{digest}' "
        f"&& '{ACCOUNT}' in assertion.google_service_accounts"
    )


def matches(value, pattern):
    return type(value) is str and re.fullmatch(pattern, value) is not None


def generation(value):
    return matches(value, r"[1-9][0-9]{0,18}") and int(value) < 2**63


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def regular(path, limit):
    # Only bounded regular local files; never read a pipe, device, or symlink.
    path = Path(path)
    expected = path.lstat()
    require(stat.S_ISREG(expected.st_mode) and expected.st_nlink == 1
            and 0 < expected.st_size <= limit, "expected a small, single-link regular file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags | getattr(os, "O_BINARY", 0)), "rb") as stream:
        actual = os.fstat(stream.fileno())
        require(os.path.samestat(expected, actual) and actual.st_nlink == 1, "file changed")
        raw = stream.read(limit + 1)
    require(len(raw) == expected.st_size, "file size changed")
    return raw


def read(path, limit=16384):
    raw = regular(path, limit)
    obj = json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                     parse_constant=lambda _: require(False, "invalid JSON value"))
    require(type(obj) is dict, "expected a JSON object")
    return raw, obj


def build_verifier():
    """Load only the reviewed bytes, without reopening the path or trusting a pyc."""
    path = Path(__file__).with_name("verify_build.py")
    source = regular(path, 65536)
    require(sha(source) == VERIFIER_SHA256, "unreviewed build verifier")
    module = {"__name__": "enable_build_check"}
    exec(compile(source, str(path), "exec"), module)
    return module["verify"]


def inspect_manifest(path):
    raw, c = read(path, 1024)
    require(
        raw == canonical(c)
        and c.keys() == {"generation", "slots", "boots", "digest", "source",
                         "seed_generation", "seed_sha256"}
        and matches(c["generation"], r"[0-9a-f]{32}")
        and type(c["slots"]) is int and c["slots"] in (1, 5)
        and type(c["boots"]) is list and len(c["boots"]) == c["slots"]
        and all(matches(v, r"[0-9a-f]{32}") for v in c["boots"])
        and len(set(c["boots"])) == c["slots"]
        and matches(c["digest"], r"sha256:[0-9a-f]{64}") and c["digest"] != OLD
        and matches(c["source"], r"[0-9a-f]{40}") and c["source"] != OLD_SOURCE
        and generation(c["seed_generation"])
        and matches(c["seed_sha256"], r"[0-9a-f]{64}"),
        "not the canonical, exact new pool manifest",
    )
    return raw, c


def check_review(raw, c, confirmation, now):
    review_bytes, r = read("review.json")
    require(confirmation == sha(review_bytes), "independently reviewed record hash required")
    require(c["slots"] == 5, "single-slot recovery requires a separate review")
    refs = ("hub_fingerprint", "retirement_sha256", "readiness_sha256", "provenance_sha256")
    require(
        r.keys() == {*refs, "manifest_sha256", "generation", "image", "source",
                     "v7_package_sha256", "v7_generation", "wrapped_generation",
                     "issued_at", "expires_at"}
        and r["manifest_sha256"] == sha(raw) and r["generation"] == c["generation"]
        and r["image"] == IMAGE + c["digest"] and r["source"] == REPO + c["source"]
        and r["v7_package_sha256"] == V7
        and generation(r["v7_generation"]) and generation(r["wrapped_generation"])
        and all(matches(r[k], r"[0-9a-f]{64}") and r[k] != "0" * 64 for k in refs)
        and len({r[k] for k in refs}) == len(refs),
        "missing or mismatched independent release evidence",
    )
    require(
        type(r["issued_at"]) is int and type(r["expires_at"]) is int
        and r["issued_at"] <= now < r["expires_at"] <= r["issued_at"] + 3600,
        "review not current",
    )
    # Bind the same external evidence the administrator actually reviewed.
    # Neither JSON fields nor hashes authenticate people or verify signatures.
    records = set()
    for kind in ("retirement", "readiness"):
        data, attestation = read(kind + ".json")
        require(
            sha(data) == r[kind + "_sha256"]
            and attestation.keys() == {"kind", "generation", "manifest_sha256",
                                       "hub_fingerprint", "record_sha256"}
            and attestation["kind"] == kind
            and all(attestation[k] == r[k] for k in ("generation", "manifest_sha256", "hub_fingerprint"))
            and matches(attestation["record_sha256"], r"[0-9a-f]{64}")
            and attestation["record_sha256"] != "0" * 64,
            "independent review record not bound to this drain and release",
        )
        records.add(attestation["record_sha256"])
    require(len(records) == 2, "expected distinct retirement and readiness records")
    provenance, _ = read("provenance.json", 16 * 1024 * 1024)
    require(sha(provenance) == r["provenance_sha256"], "changed build evidence")
    try:
        verified = build_verifier()(provenance, source=r["source"], digest=c["digest"])
    except (OSError, ValueError, subprocess.SubprocessError, AttributeError,
            TypeError, KeyError, RecursionError):
        raise Refusal("signed build verification failed; check the kit, provenance and OpenSSL") from None
    require(verified == r["provenance_sha256"], "wrong build verification receipt")
    # OpenSSL verification may take time. A stale plan must not reference a
    # different local upload or rely on revoked/replaced evidence.
    require(
        regular(FILE, 1024) == raw and regular("review.json", 16384) == review_bytes
        and all(sha(regular(k + ".json", limit)) == r[k + "_sha256"]
                for k, limit in (("retirement", 16384), ("readiness", 16384),
                                 ("provenance", 16 * 1024 * 1024))),
        "reviewed files changed during verification",
    )
    require(now <= int(time.time()) < r["expires_at"], "review expired during verification")
    return r


def check_identity(o, expected_digest):
    require(o["project"] == PROJECT, "wrong provider project")
    for key, name in (("pool", POOL), ("provider", POOL + "/providers/attestation")):
        value = o["pool"] if key == "pool" else o["providers"][0]
        require(value["name"] == name and value["state"] == "ACTIVE"
                and value.get("disabled", False) is False, "wrong or disabled pool/provider")
    p = o["providers"][0]
    require(
        p.keys() <= {"name", "state", "displayName", "description", "disabled",
                     "attributeMapping", "attributeCondition", "oidc", "actorProviders"}
        and p.get("actorProviders", []) == []
        and p["oidc"] == {"issuerUri": "https://confidentialcomputing.googleapis.com/",
                          "allowedAudiences": ["https://sts.googleapis.com"]}
        and p["attributeMapping"] == {"google.subject": "assertion.sub"}
        and p["attributeCondition"] == condition(expected_digest),
        "attestation rule or trust boundary changed",
    )
    bucket = o["bucket"]
    require(bucket["name"] == BUCKET and bucket["projectNumber"] == NUMBER
            and bucket["versioning"]["enabled"] is True
            and bucket["iamConfiguration"]["publicAccessPrevention"] == "enforced"
            and bucket["iamConfiguration"]["uniformBucketLevelAccess"]["enabled"] is True,
            "dedicated bucket ownership or protections changed")


def check_observations(o, r, c, stage, uploaded, now):
    require(stage in ("upload", "condition", "verify"), "invalid review stage")
    require(
        o.keys() == {"checked_at", "project", "pool", "providers", "bucket",
                     "state", "wrapped", "shards", "versions", "ledger_versions"}
        and type(o["checked_at"]) is int
        and max(r["issued_at"], now - 300) <= o["checked_at"] <= now < r["expires_at"]
        and type(o["providers"]) is list and len(o["providers"]) == 1
        and o["ledger_versions"] == [],
        "missing, stale or ambiguous cloud observations",
    )
    check_identity(o, c["digest"] if stage == "verify" else OLD)
    require(
        o["state"] == {"bucket": BUCKET, "name": SEED, "generation": c["seed_generation"],
                       "sha256": c["seed_sha256"]}
        and o["wrapped"] == {"bucket": BUCKET, "name": WRAPPED,
                             "generation": r["wrapped_generation"]}
        and o["shards"] == {"bucket": BUCKET, "name": SHARDS, "generation": r["v7_generation"]},
        "frozen ciphertext, wrapped key or v7 manifest changed",
    )
    if stage == "upload":
        require(uploaded is None and o["versions"] == [], "target not proven absent")
        return
    require(generation(uploaded) and type(o["versions"]) is list and len(o["versions"]) == 1,
            "one successful create receipt and exactly one current target required")
    target = o["versions"][0]
    created = target["timeCreated"]
    require(matches(created, r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z"),
            "invalid target creation time")
    stamp = datetime.fromisoformat(created[:-1]).replace(tzinfo=timezone.utc).timestamp()
    require(
        r["issued_at"] <= stamp <= o["checked_at"]
        and target == {"bucket": BUCKET, "name": OBJECT, "generation": uploaded,
                       "timeCreated": created, "sha256": r["manifest_sha256"],
                       "metageneration": "1",
                       "metadata": {"v7-generation": r["v7_generation"],
                                    "wrapped-generation": r["wrapped_generation"]}},
        "target identity, creation time or exact byte readback mismatch",
    )


def plan(args):
    raw, c = inspect_manifest(args.manifest)
    if args.stage is None:
        require(args.confirm_reviewed is None and args.uploaded_generation is None,
                "select an explicit stage")
        return (f"Offline inspection only; not approval. {c['slots']} sealed H100 slot(s).\n"
                f"Manifest SHA256: {sha(raw)}\nImage: {IMAGE}{c['digest']}\n"
                f"Source: {REPO}{c['source']}\nNo data re-upload or rights additions.")
    require(args.manifest == FILE, "run in the reviewed directory with the fixed filename")
    now = int(time.time())
    r = check_review(raw, c, args.confirm_reviewed, now)
    check_observations(read("observed.json")[1], r, c, args.stage, args.uploaded_generation, int(time.time()))
    if args.stage == "verify":
        return ("Offline readbacks match; not approval or authorization to launch. Keep the hold "
                "until the independent operator verifies retirement, readiness and the Hub fingerprint.")
    notice = ("Manual plan only. Administrator: recheck live under the exclusive freeze. "
              "Stop on drift, uncertainty or interruption. Never retry blindly.\n")
    if args.stage == "upload":
        md5 = base64.b64encode(hashlib.md5(raw, usedforsecurity=False).digest()).decode()
        pins = f"v7-generation={r['v7_generation']},wrapped-generation={r['wrapped_generation']}"
        command = ["gcloud", "storage", "cp", "./" + FILE, f"gs://{BUCKET}/{OBJECT}",
                   "--if-generation-match=0", "--print-created-message", "--content-md5=" + md5,
                   "--custom-metadata=" + pins, "--project=" + PROJECT]
        return notice + shlex.join(command) + "\nStop. Preserve the create receipt and verify the exact bytes."
    command = ["gcloud", "iam", "workload-identity-pools", "providers", "update-oidc",
               "attestation", "--location=global", "--workload-identity-pool=" + RING,
               "--project=" + PROJECT, "--attribute-condition=" + condition(c["digest"])]
    return (notice + "No conditional IAM compare-and-swap. Recheck the old rule immediately before editing.\n"
            + shlex.join(command) + "\nStop. Refresh observations, then run --verify.")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Refusal("invalid options; see --help")


def main(argv=None):
    parser = Parser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                    allow_abbrev=False)
    parser.add_argument("manifest", nargs="?", default=FILE)
    stages = parser.add_mutually_exclusive_group()
    for flag, value in (("--plan-upload", "upload"), ("--plan-condition", "condition"),
                        ("--verify", "verify"), ("--instructions", "instructions")):
        stages.add_argument(flag, action="store_const", dest="stage", const=value)
    parser.add_argument("--confirm-reviewed", metavar="SHA256")
    parser.add_argument("--uploaded-generation", metavar="N")
    try:
        argv = list(sys.argv[1:] if argv is None else argv)
        options = [a.split("=", 1)[0] for a in argv if a.startswith("--")]
        require(len(options) == len(set(options)), "ambiguous options")
        args = parser.parse_args(argv)
        if args.stage == "instructions":
            require(argv == ["--instructions"], "use --instructions alone")
        output = instructions() if args.stage == "instructions" else plan(args)
    except Refusal as exc:
        print("STOP:", exc, file=sys.stderr)
        return 2
    except (OSError, KeyError, IndexError, ValueError, TypeError, RecursionError, OverflowError):
        print("STOP: unavailable, malformed or incomplete local evidence", file=sys.stderr)
        return 2
    print(output)
    return 0


def instructions():
    return f"""Enable | Initial five-slot release only | No approval or cloud access by this planner.

Before retirement (review only)
  1. Check the kit checksum and review the proposed code and image independently.
     Use Python 3.11+ with OpenSSL on macOS or Linux for the signed build steps.
     Match the exact Git commit and digest against your trusted channel. Verify
     the supplied public provenance.json using the separate build verifier:
       python3 -I verify_build.py --provenance provenance.json --source REPOSITORY@COMMIT --digest DIGEST
     Every plan and observation repeats this exact pinned check automatically.
     No digest yet? Review the design only. Do not use an old or example digest.
     No new export, connect code, enrollment, permission or release-key trust.
  2. Agree a change window. The operator must drain and fence intake, retire
     every prior worker and pending launch, account for all outstanding results
     and ensure no prior session can still write. Silence is not retirement.
     Validate the candidate's isolation, quotas, parity, capacity and rollback
     plan independently. Keep launches blocked; no provider-data trial is needed.

After retirement (hold the exclusive provider and operator freeze through verification)
  3. The authorized owner alone checks current GCS generations in {PROJECT}.
     In gs://{BUCKET}/:
       {SEED}  (seed_generation)
       {WRAPPED}  (wrapped_generation)
       {SHARDS}  (v7_generation)
     Use object metadata, not prior versions. Stream just the exact generation
     of the seed's raw ciphertext through a trusted local SHA256 tool; verify
     transfer success, size and unchanged live generation before and after.
     Never decrypt, log or send the bytes. Share only those generation strings
     and the lowercase SHA256 with the operator through the approved channel.
  4. Operator supplies the following nonsecret, separately authenticated files.
     SHA256 fields always cover whole file bytes; no editing or reformatting.
       {FILE}: canonical exact plan, including the frozen encrypted
         state pins, five distinct boots and the Hub drain ticket as generation.
       retirement.json and readiness.json: each has exactly kind (retirement
         or readiness), generation, manifest_sha256, hub_fingerprint and
         record_sha256 of that independent external decision record.
       review.json: generation, manifest_sha256, hub_fingerprint (from
         enable_pool_fingerprint on the frozen Hub), retirement_sha256,
         readiness_sha256, provenance_sha256, image (full image@digest),
         source (repository@commit), v7_package_sha256, v7_generation,
         wrapped_generation, issued_at and expires_at (UTC epoch seconds,
         integers, maximum 1 hour). Object generations are decimal strings.
     Authenticate both decisions, the matching build-verifier output, and the
     review.json hash out of band. Hashes alone are not authorizations.
     Inspect the exact plan with python3 -I approve.py and compare every pin.

Provider administrator only (trusted CLI, private directory, no concurrent changes)
  5. R = independently confirmed review.json SHA256, S = owner's seed SHA256.
     The optional observe.py reads only selected metadata. It creates a fresh
     local observed.json; archive it securely after each stage. No credentials,
     exports or object bodies go in the kit. Observations expire in 5 minutes.
       python3 -I observe.py --owner-read-only --confirm-reviewed R --seed-sha256 S
       python3 -I approve.py --plan-upload --confirm-reviewed R
     Recheck live under the freeze. If explicitly approved, review and manually
     execute just the single proposed create. Require its confirmed generation N
     and verify raw bytes at gs://{BUCKET}/{OBJECT}#N.
     H = SHA256 of that independent readback, not the proposed local file.
  6. With fresh evidence, before changing the rule:
       python3 -I observe.py --owner-read-only --confirm-reviewed R --seed-sha256 S --uploaded-generation N --uploaded-sha256 H
       python3 -I approve.py --plan-condition --uploaded-generation N --confirm-reviewed R
     Re-read the old attestation rule immediately. Only the digest can change.
     The rule gates the image, service account and confidential GPU mode; the
     reviewed worker, Hub and operator must enforce the five-slot limit.
     Only the administrator may manually approve the exact condition change.
  7. After propagation, refresh metadata and confirm the exact new rule:
       python3 -I observe.py --owner-read-only --confirm-reviewed R --seed-sha256 S --uploaded-generation N --uploaded-sha256 H --after-condition
       python3 -I approve.py --verify --uploaded-generation N --confirm-reviewed R
     Keep holds until the independent operator confirms the live readbacks,
     retired state, authority, readiness and unchanged Hub fingerprint. This kit
     does not release the Hub or launch a worker.

Stop on any uncertainty, expired review, changed state, partial write or lost
response; never overwrite, delete, blindly retry or switch back to the old
ledger. A 5 to 1 fallback requires separate review and a fresh grant. This
create-only planner cannot authorize it."""


if __name__ == "__main__":
    sys.exit(main())
