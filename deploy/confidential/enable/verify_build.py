"""Offline check of an Enable successor's Cloud Build evidence. No Hub or cloud calls.

Supply the source and digest from independent release review, not from the
provenance file. This checks the signed build record, not provider approval,
runtime attestation, the safety of the source, or permission to start a VM.
Run with Python 3.11+ in isolated mode (-I -B) on Linux or macOS with OpenSSL.
"""
import argparse
import base64
import contextlib
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys


REPO = "https://github.com/dryingpaint/biomodelbench-private-eval"
IMAGE = "us-central1-docker.pkg.dev/biomodelbench/bmb/sealed-node"
OLD_SOURCE = REPO + "@fe5ea8c61cfa79d6bbb6813c4ec3c72bb59ad2c8"
OLD_DIGEST = "sha256:34b18861fe731d994b4efc88ea82040154ce7209674bb9e7701785ce52e8d518"
MAX_BYTES = 16 * 1024 * 1024
SLSA = "https://slsa.dev/provenance/v1"
TYPE = "application/vnd.in-toto+json"
BUILDER = "https://cloudbuild.googleapis.com/GoogleHostedWorker"
BUILD_TYPE = "https://cloud.google.com/build/gcb-buildtypes/google-worker/v1"

# Same pinned Google verification key as ../verify-image.sh. Never accept a
# public key, verifier path or trust policy from the provenance or caller.
KEY_ID = ("projects/verified-builder/locations/global/keyRings/attestor/"
          "cryptoKeys/google-hosted-worker/cryptoKeyVersions/1")
GOOGLE_KEY = b"""-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEg9KII7kzr/30HBluf00y9WwtMFkE
qc3oCcFVH3QJ37IBLUv/MUApbnNHFfD75ayJ/a0F45xa+MLv5zoep+GxsA==
-----END PUBLIC KEY-----
"""


class Refused(ValueError):
    """Safe to display; never includes operator-supplied JSON or subprocess diagnostics."""


def _require(ok, reason="Malformed Cloud Build evidence."):
    if not ok:
        raise Refused(reason)


def _unique(pairs):
    result = {}
    for name, value in pairs:
        _require(name not in result, "Duplicate JSON field.")
        result[name] = value
    return result


def _json(data):
    obj = json.loads(data.decode("utf-8"), object_pairs_hook=_unique,
                     parse_constant=lambda _: _require(False))
    _require(isinstance(obj, dict))
    return obj


def _decode(text):
    # Cloud Build can use standard or URL-safe base64, with or without padding.
    _require(isinstance(text, str) and text)
    data = base64.b64decode(text + "=" * (-len(text) % 4), altchars=b"-_", validate=True)
    encoded = base64.b64encode(data).decode("ascii")
    url = encoded.replace("+", "-").replace("/", "_")
    _require(text in (encoded, encoded.rstrip("="), url, url.rstrip("=")))
    return data


@contextlib.contextmanager
def _pipe(data):
    # Only the pinned public key and a bounded signature go through these pipes.
    # Keep all three inputs off disk; the signed payload travels over stdin.
    read, write = os.pipe()
    try:
        with os.fdopen(write, "wb") as out:
            out.write(data)
        yield read
    finally:
        os.close(read)


def _verify_signature(body, signature):
    _require(0 < len(signature) <= 72)
    executable = shutil.which("openssl", path=os.defpath)
    _require(executable, "System OpenSSL is unavailable.")
    kind = TYPE.encode("ascii")
    pae = b"DSSEv1 %d %s %d %s" % (len(kind), kind, len(body), body)
    with _pipe(GOOGLE_KEY) as key, _pipe(signature) as sig:
        result = subprocess.run(
            [executable, "dgst", "-sha256", "-verify", f"/dev/fd/{key}",
             "-signature", f"/dev/fd/{sig}"],
            input=pae, pass_fds=(key, sig), timeout=10, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, env={"PATH": os.defpath, "LC_ALL": "C",
                                          "OPENSSL_CONF": os.devnull},
        )
    _require(result.returncode == 0 and result.stdout.strip() == b"Verified OK",
             "Google Cloud Build signature did not verify.")


def _subjects(subjects, commit, digest):
    # Google can include both the untagged name and the tagged name, with
    # https:// prefixes. Never accept a different image, tag or digest.
    reason = "Signed subjects do not match the selected Enable image."
    _require(isinstance(subjects, list) and 1 <= len(subjects) <= 3, reason)
    tagged = IMAGE + ":enable-five-" + commit[:12]
    names = set()
    for subject in subjects:
        name = subject["name"].removeprefix("https://")
        _require(name in (IMAGE, tagged, IMAGE + "@" + digest) and name not in names
                 and subject["digest"]["sha256"] == digest[7:], reason)
        names.add(name)
    _require(tagged in names, reason)


def _recipe(external, commit):
    # A manually submitted --config is not pinned by the Git source checkout.
    # Check the actual signed steps as well as the resulting image name.
    # https://docs.cloud.google.com/build/gcb-buildtypes/google-worker/v1
    reason = "Expected the two reviewed Enable build steps."
    subs = {"_TAG": commit[:12]}
    _require(external.keys() <= {"buildConfig", "buildConfigSource", "sourceToBuild",
                                 "substitutions"}, reason)
    _require(external.get("substitutions", {}) in ({}, subs), "Unexpected image substitution.")
    if "buildConfigSource" in external:
        source = external["buildConfigSource"]
        _require(source["path"] == "deploy/confidential/enable/cloudbuild.yaml"
                 and source.get("pathAutoDetect", False) is False
                 and "buildConfig" not in external, "Unexpected build configuration source.")
        return
    _require("buildConfig" in external, "Missing signed Enable build configuration.")
    config = _json(_decode(external["buildConfig"]))
    _require(config.keys() <= {"steps", "options", "substitutions", "sourceProvenance", "images"},
             reason)
    _require(config["sourceProvenance"] == {
        "resolvedGitSource": {"url": REPO, "revision": commit}
    }, "Unexpected source in the signed inline build.")
    _require(config["substitutions"] == subs, "Unexpected build substitution.")
    # Native Git submissions include telemetry in each completed step. Do
    # not discard other fields: e.g. entrypoint, env, dir, script and volumes
    # would alter what runs even if both docker argument lists still matched.
    steps = config["steps"]
    docker = "gcr.io/cloud-builders/docker"
    _require(isinstance(steps, list) and len(steps) == 2, reason)
    target = IMAGE + ":enable-five-" + commit[:12]
    for step, file, tag in (
        (steps[0], "deploy/confidential/Dockerfile", "bmb-enable-base:local"),
        (steps[1], "deploy/confidential/enable/Dockerfile", target),
    ):
        _require(step.keys() <= {"name", "args", "pullTiming", "timing", "status"}
                 and step["name"] == docker and step["status"] == "SUCCESS"
                 and step["args"] == ["build", "-f", file, "-t", tag, "."], reason)
    options = config["options"]
    _require(config.get("images", [target]) == [target]
             and options["requestedVerifyOption"] == "VERIFIED"
             and options["diskSizeGb"] in ("100", 100) and options.get("pool", {}) == {}
             and options.keys() <= {"diskSizeGb", "requestedVerifyOption", "logging", "pool",
                                    "workerRelease"},
             reason)


def _source(predicate, commit):
    definition = predicate["buildDefinition"]
    run = predicate["runDetails"]
    _require(run["builder"]["id"] == BUILDER and definition["buildType"] == BUILD_TYPE
             and re.fullmatch(r"https://cloudbuild\.googleapis\.com/v1/projects/biomodelbench/"
                              r"locations/us-central1/builds/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}",
                              run["metadata"]["invocationId"]), "Unexpected build platform.")
    repo = "git+" + REPO
    reason = "Signed source does not match the selected public commit."
    deps = definition["resolvedDependencies"]
    _require(isinstance(deps, list))
    sources = [d for d in deps if d["uri"].startswith("git+") or "gitCommit" in d.get("digest", {})]
    _require(len(sources) == 1 and sources[0]["uri"] in (repo, repo + "@" + commit)
             and sources[0]["digest"].get("gitCommit") == commit
             and sources[0]["digest"].get("sha1", commit) == commit, reason)
    external = definition.get("externalParameters", {})
    for field in ("sourceToBuild", "buildConfigSource"):
        if field in external:
            source = external[field]
            _require(source["repository"] == repo and source["ref"] == commit
                     and not source.get("dir"), reason)
    _recipe(external, commit)


def verify(data, *, source, digest):
    """Validate one exact release. Do not combine evidence from distinct envelopes."""
    _require(isinstance(source, str) and re.fullmatch(re.escape(REPO) + "@[0-9a-f]{40}", source)
             and source != OLD_SOURCE, "Expected the new upstream repository@commit.")
    _require(isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
             and digest != OLD_DIGEST, "Expected a new sha256 image digest.")
    commit = source.split("@")[1]
    _require(isinstance(data, bytes) and 0 < len(data) <= MAX_BYTES)
    try:
        report = _json(data)
        summary = report.get("image_summary", {})
        _require(summary.get("digest", digest) == digest
                 and summary.get("fully_qualified_digest", IMAGE + "@" + digest) == IMAGE + "@" + digest,
                 "Artifact summary conflicts with the selected digest.")
        entries = report["provenance_summary"]["provenance"]
        _require(isinstance(entries, list) and 0 < len(entries) <= 64)
        found = False
        for entry in entries:
            envelope = entry["envelope"]
            body = _decode(envelope["payload"])
            statement = _json(body)
            if statement.get("predicateType") != SLSA:
                continue
            _require(envelope["payloadType"] == TYPE)
            signatures = envelope["signatures"]
            _require(isinstance(signatures, list))
            matches = [s for s in signatures if s.get("keyid") == KEY_ID]
            _require(len(matches) == 1, "Expected one Google Cloud Build signature.")
            _verify_signature(body, _decode(matches[0]["sig"]))
            _require(statement["_type"] in ("https://in-toto.io/Statement/v1",
                                            "https://in-toto.io/Statement/v0.1"))
            _subjects(statement["subject"], commit, digest)
            _source(statement["predicate"], commit)
            found = True
        _require(found, "No Google-signed SLSA v1 build record.")
        return hashlib.sha256(data).hexdigest()
    except Refused:
        raise
    except (KeyError, IndexError, TypeError, AttributeError, ValueError, RecursionError) as exc:
        raise Refused("Malformed Cloud Build evidence.") from exc


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Refused("Invalid options; see --help.")


def _read(path):
    before = os.lstat(path)
    _require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= MAX_BYTES,
             "Expected a bounded regular file.")
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        opened = os.fstat(fd)
        _require(stat.S_ISREG(opened.st_mode) and os.path.samestat(before, opened))
        data = stream.read(MAX_BYTES + 1)
        after = os.fstat(fd)
        _require(len(data) == before.st_size == after.st_size
                 and before.st_ctime_ns == after.st_ctime_ns, "Build record changed during read.")
    return data


def main(argv=None):
    parser = _Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--provenance", required=True, help="Local Cloud Build provenance JSON")
    parser.add_argument("--source", required=True, help=REPO + "@<40 lowercase hex>")
    parser.add_argument("--digest", required=True, help="sha256:<64 lowercase hex>")
    try:
        argv = list(sys.argv[1:] if argv is None else argv)
        options = [a.split("=", 1)[0] for a in argv if a.startswith("--")]
        _require(len(options) == len(set(options)), "Ambiguous options.")
        args = parser.parse_args(argv)
        record = verify(_read(args.provenance), source=args.source, digest=args.digest)
    except Refused as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    except (OSError, subprocess.SubprocessError):
        print("FAILED: unable to read the record or run OpenSSL.", file=sys.stderr)
        return 1
    print(f"Verified Google-signed SLSA v1: {IMAGE}@{args.digest}\nSource: {args.source}\n"
          f"Provenance SHA256: {record}\n"
          "Build evidence only. No provider approval or launch permission.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
