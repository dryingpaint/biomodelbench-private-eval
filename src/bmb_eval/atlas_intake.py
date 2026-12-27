"""Operator-reviewed adapters which can run locally before an interactive sealed upload."""
import hashlib
import os
import re
import subprocess
import tempfile
from pathlib import Path

# Never execute code just because it was included in an enrollment. These are
# fingerprints of the reviewed contract and converter, not patient or panel data.
APPROVED = {
    ("cc66d0b10fc618b0366c8efa8fe6ec698ded7b160be81d5043e6f36c0dfb21f5",
     "112a96b8a8751a51268a3bde9ae5ee8b40520e66f674c80b16f7c18d52029c24"),
    ("a8919e910e61c02625086420be58054c87b6b9ee08de751e8c2dd8acd64210f3",
     "112a96b8a8751a51268a3bde9ae5ee8b40520e66f674c80b16f7c18d52029c24"),
    # Enable v7: only the revision and validation / agent-final limits changed.
    ("d38553d439ab41620d945e621fd42f832937a272a6b3c8a2378a0e754fbefc97",
     "112a96b8a8751a51268a3bde9ae5ee8b40520e66f674c80b16f7c18d52029c24"),
}


def reviewed(pkg):
    files = pkg.get("files", {})
    values = [files.get(name) for name in ("contract.yaml", "prepare_atlas.py")]
    if (not all(isinstance(v, str) for v in values)
            or tuple(hashlib.sha256(v.encode()).hexdigest() for v in values) not in APPROVED):
        raise SystemExit("No reviewed Atlas preprocessor for this revision; no cohort was read.")
    return values[1]


def verify_release(home, hub, pkg, conf, project, stack):
    reviewed(pkg)
    task = pkg["task"]
    if (not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", task) or conf.get("pilot_task") != task
            or conf.get("bundle_format") not in (2, 3) or hub != "https://eval.biomodelbench.org"
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", conf.get("digest") or "")
            or not re.fullmatch(r"https://github\.com/dryingpaint/biomodelbench-private-eval@[0-9a-f]{40}", conf.get("source") or "")
            or not ((conf.get("upload_only") is True and not conf.get("pilot_project"))
                    or (conf.get("pilot_project") and not conf.get("upload_only")))
            or project in ("biomodelbench",conf.get("pilot_project"))):
        raise SystemExit("Expected a dedicated Atlas release and your own data project; no cohort was read.")
    temp = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="bmb-verify-")))
    verifier = temp / "verify-image.sh"
    bundled = home / "app/deploy/confidential/verify-image.sh"
    if not bundled.is_file():
        raise SystemExit("Run the official confidential.sh installer for Atlas uploads.")
    verifier.write_bytes(bundled.read_bytes().replace(b"__PILOT_QUERY__", ("?task="+task).encode()))
    subprocess.run(["sh", str(verifier)], check=True, env={**os.environ, "BMB_HUB":hub,
                   "BMB_EXPECT_DIGEST":conf["digest"], "BMB_EXPECT_SOURCE":conf["source"]})


def convert(home, atlas, mapping, pkg, stack):
    script_text = reviewed(pkg)
    if not (atlas.is_dir() and (atlas/"paired_images.csv").is_file() and mapping.is_file()):
        raise SystemExit("Use the export folder containing paired_images.csv and its panel/split mapping CSV.")
    if home.resolve().is_relative_to(atlas.resolve()):
        raise SystemExit("Keep the BioModelBench installation outside the export folder.")
    temp = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="atlas-", dir=home)))
    tool = temp / "prepare_atlas.py"
    tool.write_text(script_text, encoding="utf8")
    out = temp / "normalized"
    subprocess.run([str(home/"bin/uv"), "run", "--script", str(tool), "--atlas", str(atlas),
                    "--mapping", str(mapping), "--out", str(out)], cwd=temp, check=True)
    return out
