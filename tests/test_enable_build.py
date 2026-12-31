"""No cloud, Hub, operator inputs or credentials. The synthetic signer lives in RAM only."""
import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "deploy" / "confidential"
SPEC = importlib.util.spec_from_file_location("offline_build", DIR / "enable" / "verify_build.py")
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

COMMIT = "f1" * 20
SOURCE = check.REPO + "@" + COMMIT
DIGEST = "sha256:" + "a2" * 32
TAGGED = check.IMAGE + ":enable-five-" + COMMIT[:12]
TARGET = check.IMAGE.replace("biomodelbench", "$PROJECT_ID") + ":enable-five-${_TAG}"
INVOCATION = ("https://cloudbuild.googleapis.com/v1/projects/biomodelbench/"
              "locations/us-central1/builds/01234567-1234-5678-9abc-123456789abc")


def recipe():
    timing = {"startTime": "2026-01-01T00:00:00Z", "endTime": "2026-01-01T00:01:00Z"}
    return {
        "steps": [
            {"name": "gcr.io/cloud-builders/docker",
             "timing": timing, "pullTiming": timing, "status": "SUCCESS",
             "args": ["build", "-f", "deploy/confidential/Dockerfile", "-t",
                      "bmb-enable-base:local", "."]},
            {"name": "gcr.io/cloud-builders/docker",
             "timing": timing, "pullTiming": timing, "status": "SUCCESS",
             "args": ["build", "-f", "deploy/confidential/enable/Dockerfile", "-t", TAGGED, "."]},
        ],
        "options": {"diskSizeGb": "100", "requestedVerifyOption": "VERIFIED", "pool": {},
                    "logging": "LEGACY", "workerRelease": "synthetic"},
        "sourceProvenance": {"resolvedGitSource": {"url": check.REPO, "revision": COMMIT}},
        "substitutions": {"_TAG": COMMIT[:12]},
    }


def inline(config):
    return base64.b64encode(json.dumps(config).encode()).decode()


def statement():
    return {
        "_type": "https://in-toto.io/Statement/v1",
        "predicateType": "https://slsa.dev/provenance/v1",
        "subject": [
            {"name": "https://" + check.IMAGE, "digest": {"sha256": DIGEST[7:]}},
            {"name": "https://" + TAGGED, "digest": {"sha256": DIGEST[7:]}},
        ],
        "predicate": {
            "runDetails": {"builder": {"id": "https://cloudbuild.googleapis.com/GoogleHostedWorker"},
                           "metadata": {"invocationId": INVOCATION}},
            "buildDefinition": {
                "buildType": "https://cloud.google.com/build/gcb-buildtypes/google-worker/v1",
                "externalParameters": {
                    "substitutions": {},
                    "buildConfig": inline(recipe()),
                },
                "resolvedDependencies": [
                    {"uri": "git+" + check.REPO, "digest": {"gitCommit": COMMIT}},
                    {"uri": "gcr.io/cloud-builders/docker", "digest": {"sha256": "d" * 64}},
                ],
            },
        },
    }


def record(*envelopes):
    return json.dumps({"provenance_summary": {"provenance": [
        {"envelope": item} for item in envelopes
    ]}}).encode()


def openssl(*args, **kwargs):
    return subprocess.check_output(
        [shutil.which("openssl", path=os.defpath), *args], timeout=10,
        env={"PATH": os.defpath, "LC_ALL": "C", "OPENSSL_CONF": os.devnull}, **kwargs,
    )


class BuildEvidence(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.signer = openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout")
        cls.public = openssl("pkey", "-pubout", input=cls.signer)

    def envelope(self, stmt=None, *, raw=None):
        body = json.dumps(stmt or statement(), indent=2).encode() if raw is None else raw
        kind = "application/vnd.in-toto+json"
        pae = f"DSSEv1 {len(kind)} {kind} {len(body)} ".encode() + body
        # Synthetic signature generated independently from the verification code.
        read, write = os.pipe()
        try:
            with os.fdopen(write, "wb") as out:
                out.write(self.signer)
            sig = openssl("dgst", "-sha256", "-sign", f"/dev/fd/{read}",
                          input=pae, pass_fds=(read,))
        finally:
            os.close(read)
        return {"payload": base64.b64encode(body).decode(), "payloadType": kind,
                "signatures": [{"keyid": check.KEY_ID,
                                "sig": base64.urlsafe_b64encode(sig).decode().rstrip("=")}]}

    def verify(self, data, source=SOURCE, digest=DIGEST):
        # Only our in-process fixture trusts the throwaway signer. CLI has no key option.
        with patch.object(check, "GOOGLE_KEY", self.public):
            return check.verify(data, source=source, digest=digest)

    def test_trust_anchor_and_old_release_match_existing_review(self):
        prior = (DIR / "verify-image.sh").read_bytes()
        self.assertIn(check.GOOGLE_KEY, prior)
        self.assertIn(check.KEY_ID.encode(), prior)
        self.assertNotEqual(check.GOOGLE_KEY, self.public)
        pin = (ROOT / "src" / "bmb_eval" / "enable_shared.py").read_text()
        for value in (check.OLD_DIGEST, check.OLD_SOURCE, check.IMAGE):
            self.assertIn(value, pin)
        build = (DIR / "enable" / "cloudbuild.yaml").read_text()
        self.assertIn(TARGET, build)
        for step in recipe()["steps"]:
            self.assertIn(step["name"], build)
            args = ", ".join(step["args"]).replace(TAGGED, TARGET)
            self.assertIn(args, " ".join(build.replace('"', "").split()))

    def test_generated_signature_only_passes_under_fixture_anchor(self):
        env = self.envelope()
        env["public_key"] = self.public.decode()
        env["signatures"][0]["publicKey"] = self.public.decode()
        self.verify(record(env))
        with self.assertRaisesRegex(check.Refused, "signature did not verify"):
            check.verify(record(env), source=SOURCE, digest=DIGEST)

    def test_signed_exact_image_and_source(self):
        for name in (check.IMAGE, check.IMAGE + "@" + DIGEST, TAGGED):
            stmt = statement()
            if name == TAGGED:
                stmt["subject"] = [{"name": TAGGED, "digest": {"sha256": DIGEST[7:]}}]
            else:
                stmt["subject"][0]["name"] = name
            env = self.envelope(stmt)
            data = record(env)
            self.assertEqual(self.verify(data), hashlib.sha256(data).hexdigest())
            sig = env["signatures"][0]
            sig["sig"] = base64.b64encode(base64.urlsafe_b64decode(sig["sig"] + "==")).decode()
            self.verify(record(env))

    def test_native_git_full_commit_uri(self):
        stmt = statement()
        source = stmt["predicate"]["buildDefinition"]["resolvedDependencies"][0]
        source["uri"] += "@" + COMMIT
        self.verify(record(self.envelope(stmt)))
        for suffix in ("@refs/heads/main", "@" + "3" * 40, "/extra", ".git", "?ref=" + COMMIT):
            source["uri"] = "git+" + check.REPO + suffix
            with self.assertRaisesRegex(check.Refused, "source"):
                self.verify(record(self.envelope(stmt)))

    def test_platform_and_parameter_drift(self):
        stmt = statement()
        predicate = stmt["predicate"]
        definition = predicate["buildDefinition"]
        external = definition["externalParameters"]
        external["sourceToBuild"] = {"repository": "git+" + check.REPO, "ref": COMMIT}
        for item, key, bad in ((definition, "buildType", "local"),
                               (predicate["runDetails"]["builder"], "id", "other-worker"),
                               (predicate["runDetails"]["metadata"], "invocationId",
                                INVOCATION.replace("biomodelbench", "another-project")),
                               (external["sourceToBuild"], "repository", "other"),
                               (external["sourceToBuild"], "ref", "refs/heads/main"),
                               (external["substitutions"], "_TAG", "a" * 12)):
            with patch.dict(item, {key: bad}), self.assertRaises(check.Refused):
                self.verify(record(self.envelope(stmt)))

    def test_inline_and_repository_config(self):
        stmt = statement()
        params = stmt["predicate"]["buildDefinition"]["externalParameters"]
        params["sourceToBuild"] = {"repository": "git+" + check.REPO, "ref": COMMIT}
        params["substitutions"] = {"_TAG": COMMIT[:12]}
        config = recipe()
        config["images"] = [TAGGED]
        params["buildConfig"] = inline(config)
        self.verify(record(self.envelope(stmt)))
        params["buildConfigSource"] = dict(params["sourceToBuild"],
                                          path="deploy/confidential/enable/cloudbuild.yaml")
        with self.assertRaises(check.Refused):  # conflicting recipe sources
            self.verify(record(self.envelope(stmt)))
        del params["buildConfig"]
        self.verify(record(self.envelope(stmt)))
        params["buildConfigSource"]["path"] = "deploy/confidential/cloudbuild.yaml"
        with self.assertRaises(check.Refused):
            self.verify(record(self.envelope(stmt)))
        del params["buildConfigSource"]
        with self.assertRaises(check.Refused):
            self.verify(record(self.envelope(stmt)))

    def test_signed_but_divergent_build_steps(self):
        stmt = statement()
        params = stmt["predicate"]["buildDefinition"]["externalParameters"]
        for change in (lambda c: c["steps"].reverse(),
                       lambda c: c["steps"].pop(),
                       lambda c: c["steps"].append(c["steps"][0]),
                       lambda c: c["steps"][0].update(entrypoint="unreviewed"),
                       lambda c: c["steps"][1].update(status="FAILURE"),
                       lambda c: c["steps"][1].update(args=[]),
                       lambda c: c["steps"][1]["args"].insert(-1, "--pull"),
                       lambda c: c["steps"][1]["args"].__setitem__(2, "other/Dockerfile"),
                       lambda c: c["options"].update(env=["UNREVIEWED=true"]),
                       lambda c: c["options"].update(requestedVerifyOption="NOT_VERIFIED"),
                       lambda c: c["options"].update(pool={"name": "private"}),
                       lambda c: c["sourceProvenance"]["resolvedGitSource"].update(url="other"),
                       lambda c: c["sourceProvenance"]["resolvedGitSource"].update(revision="a" * 40),
                       lambda c: c.update(unknown={"steps": []}),
                       lambda c: c.update(substitutions={"_TAG": "old"}),
                       lambda c: c.update(images=[TAGGED, "extra"])):
            config = recipe()
            change(config)
            params["buildConfig"] = inline(config)
            with self.assertRaises(check.Refused):
                self.verify(record(self.envelope(stmt)))

    def test_unsigned_summary_cannot_replace_or_contradict_signed_fields(self):
        report = json.loads(record(self.envelope()))
        report["image_summary"] = {"digest": DIGEST, "fully_qualified_digest": check.IMAGE + "@" + DIGEST}
        self.verify(json.dumps(report).encode())
        report["image_summary"]["digest"] = check.OLD_DIGEST
        with self.assertRaisesRegex(check.Refused, "summary"):
            self.verify(json.dumps(report).encode())

    def test_legacy_alone_not_sufficient(self):
        legacy = self.envelope({"predicateType": "https://slsa.dev/provenance/v0.2"})
        self.verify(record(legacy, self.envelope()))
        for data in (record(), record(legacy)):
            with self.assertRaises(check.Refused):
                self.verify(data)

    def test_exact_review_inputs(self):
        data = record(self.envelope())
        for source in (check.OLD_SOURCE, SOURCE.upper(), SOURCE[:-1], SOURCE + "0", SOURCE + "\n",
                       check.REPO + "@main", SOURCE.replace("github.com", "example.org"),
                       check.REPO + "@" + "c" * 40, None):
            with self.subTest(source=source), self.assertRaises(check.Refused):
                self.verify(data, source=source)
        for digest in (check.OLD_DIGEST, DIGEST.upper(), DIGEST[7:], DIGEST[:-1], DIGEST + "0",
                       DIGEST + "\n", "sha256:" + "c" * 64, None):
            with self.subTest(digest=digest), self.assertRaises(check.Refused):
                self.verify(data, digest=digest)

    def test_wrong_signed_subject(self):
        for name, digest in (("other", DIGEST), (check.IMAGE + ":latest", DIGEST),
                             (check.IMAGE + ":" + COMMIT[:12], DIGEST),
                             (check.IMAGE + ":enable-five-" + "d" * 12, DIGEST),
                             (check.IMAGE, "sha256:" + "c" * 64)):
            stmt = statement()
            stmt["subject"][0] = {"name": name, "digest": {"sha256": digest[7:]}}
            with self.assertRaisesRegex(check.Refused, "subject"):
                self.verify(record(self.envelope(stmt)))
        stmt = statement()
        stmt["subject"] *= 2
        with self.assertRaisesRegex(check.Refused, "subject"):
            self.verify(record(self.envelope(stmt)))
        stmt = statement()
        stmt["subject"].pop()
        with self.assertRaisesRegex(check.Refused, "subject"):
            self.verify(record(self.envelope(stmt)))

    def test_wrong_or_ambiguous_signed_dependency(self):
        good = {"uri": "git+" + check.REPO, "digest": {"gitCommit": COMMIT}}
        wrong = {**good, "digest": {"gitCommit": "d" * 40}}
        foreign = {**good, "uri": good["uri"] + "-other"}
        for deps in ([], [foreign], [wrong], [wrong, foreign], [good, wrong], [good, foreign]):
            stmt = statement()
            stmt["predicate"]["buildDefinition"]["resolvedDependencies"] = deps
            with self.assertRaisesRegex(check.Refused, "source"):
                self.verify(record(self.envelope(stmt)))

    def test_no_cross_envelope_mix(self):
        wrong = statement()
        wrong["subject"][0]["digest"]["sha256"] = "d" * 64
        valid, other = self.envelope(), self.envelope(wrong)
        for entries in ((valid, other), (other, valid)):
            with self.assertRaises(check.Refused):
                self.verify(record(*entries))

    def test_tampered_payload_signature_and_type(self):
        env = self.envelope()
        # Same JSON value, different bytes. Re-serializing before verification is unsafe.
        changed = base64.b64encode(base64.b64decode(env["payload"]) + b" ").decode()
        for field, value in (("payload", changed), ("payload", env["payload"] + "!"),
                             ("payloadType", "text/plain"), ("signatures", []),
                             ("signatures", env["signatures"] * 2),
                             ("signatures", [{"keyid": "another", "sig": "AA=="}]),
                             ("signatures", [{"keyid": check.KEY_ID, "sig": "AA=="}])):
            with self.subTest(field=field), self.assertRaises(check.Refused):
                self.verify(record({**env, field: value}))

    def test_malformed_records_rejected_without_subprocess(self):
        env = self.envelope()
        duplicate = b'{"_type":"other",' + json.dumps(statement()).encode()[1:]
        with patch.object(check.subprocess, "run", side_effect=AssertionError):
            for data in (b"", b"{", b"\xff", b"null", b"[]", b'{"x":NaN}', b"[" * 2000,
                         b'{"x":1,"x":2}', b'{"provenance_summary":[]}', record(None),
                         record({**env, "payload": base64.b64encode(duplicate).decode()}),
                         record({**env, "payload": "bad$"}), record(*([env] * 65))):
                with self.assertRaises(check.Refused):
                    self.verify(data)
            with patch.object(check, "MAX_BYTES", 16), self.assertRaises(check.Refused):
                self.verify(record(env))

    def test_fail_closed_without_openssl(self):
        data = record(self.envelope())
        with patch.object(check.shutil, "which", return_value=None), self.assertRaises(check.Refused):
            self.verify(data)

    def test_cli_reports_only_checked_release_and_file_hash(self):
        data = record(self.envelope())
        args = ["--source", SOURCE, "--digest", DIGEST, "--provenance", "synthetic.json"]
        with patch.object(check, "_read", return_value=data), patch.object(check, "GOOGLE_KEY", self.public):
            with contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(check.main(args), 0)
                text = out.getvalue()
                self.assertIn(hashlib.sha256(data).hexdigest(), text)
                self.assertIn(check.IMAGE + "@" + DIGEST, text)
                self.assertIn(SOURCE, text)
                self.assertIn("No provider approval", text)
            timeout = subprocess.TimeoutExpired("sensitive diagnostics", 10)
            with patch.object(check.subprocess, "run", side_effect=timeout), \
                    contextlib.redirect_stderr(io.StringIO()) as err:
                self.assertEqual(check.main(args), 1)
                self.assertNotIn("sensitive", err.getvalue())

    def test_no_read_of_a_directory_or_changed_file(self):
        with self.assertRaises(check.Refused):
            check._read(DIR)
        self.assertEqual(check._read(__file__), Path(__file__).read_bytes())
        with patch.object(check.os.path, "samestat", return_value=False):
            with self.assertRaises(check.Refused):
                check._read(__file__)

    def test_cli_does_not_print_input_or_offer_key_override(self):
        args = ["--source", SOURCE, "--digest", DIGEST, "--provenance", __file__]
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(check.main(args), 1)
            self.assertEqual(out.getvalue(), "")
            self.assertTrue(err.getvalue().startswith("FAILED: "))
            self.assertNotIn(__file__, err.getvalue())
            self.assertEqual(check.main(args + ["--key", "untrusted"]), 1)
            self.assertEqual(check.main(args + ["--source=" + SOURCE]), 1)
            self.assertIn("Ambiguous options", err.getvalue())


if __name__ == "__main__":
    unittest.main()
