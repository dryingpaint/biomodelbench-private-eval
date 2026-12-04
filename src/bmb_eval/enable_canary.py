"""Manual, create-only shared H100 smoke test. No provider enrollment is eligible."""
from __future__ import annotations

import hashlib
import json
import re

from . import sealed_launcher as vm

TASK = "he_cell_protein_v6_synthetic_canary"
ORIGINAL = "he_cell_protein_v1"
PACKAGE = "5618ddeae63c249019573f7217217aad430f09aa662129d75c0778181630e434"
PROJECT = "biomodelbench"
NUMBER = "415599994852"
DIGEST = "sha256:513fdd47a2b023333180bc7cfeb69fc31cb8af3d5c43edfecdb3ce06ff8aef91"
IMAGE = f"us-central1-docker.pkg.dev/{PROJECT}/bmb/sealed-node@{DIGEST}"
ACCOUNT = f"bmb-enable-canary@{PROJECT}.iam.gserviceaccount.com"
ZONE = "us-central1-a"


def verified_fixture(files):
    # The only permitted difference from the public v6 package is its task ID.
    contract = files.get("contract.yaml")
    prefix = f"id: {TASK}\n"
    if not isinstance(contract, str) or not contract.startswith(prefix):
        raise ValueError("Expected the synthetic-only task ID")
    normalized = {**files, "contract.yaml": f"id: {ORIGINAL}\n" + contract[len(prefix):]}
    packed = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(packed).hexdigest() != PACKAGE:
        raise ValueError("Expected the pinned public v6 fixture, contract and scorer")


def run(store):
    code = store.code_for(TASK)
    enrolled = store.enrollment(code) if code else None
    if not enrolled or enrolled[0] != TASK or not re.fullmatch(r"node_[a-f0-9]{12}", enrolled[2] or ""):
        raise ValueError("The independent BMB synthetic enrollment is not connected")
    _, files, node, _ = enrolled
    verified_fixture(files)
    ns = hashlib.sha256(("bmb-stream:" + code).encode()).hexdigest()[:16]
    if store.setting("sealed_isolation:" + node) != {"task": TASK, "namespace": ns}:
        raise ValueError("Wrong synthetic isolation namespace")
    if [r[0] for r in store.q("SELECT task FROM node_tasks WHERE node_id=?", (node,))] != [TASK]:
        raise ValueError("Not a single-task synthetic node")
    conf = store.setting("sealed_pilot:" + TASK) or {}
    required = {"pilot_task": TASK, "pilot_project": PROJECT, "bundle_format": 2,
                "digest": DIGEST, "image": IMAGE, "workload_sa": ACCOUNT}
    if (conf.get("upload_only") or conf.get("gpu_preview") or
            not all(conf.get(k) == v for k, v in required.items())):
        raise ValueError("Synthetic scoring release not configured")
    row = store.q("SELECT confidential FROM nodes WHERE id=?", (node,), one=True)
    ring = f"bmb-s-{ns}"
    expected = {"PROVIDER_PROJECT_NUMBER": NUMBER, "PROVIDER_ID": "attestation", "POOL": ring,
                "KEY": f"projects/{PROJECT}/locations/us-central1/keyRings/{ring}/cryptoKeys/data",
                "BUCKET": f"gs://{PROJECT}-{ring}", "digest": DIGEST}
    if not row or not row[0] or json.loads(row[0]) != expected:
        raise ValueError("Not the BMB-owned synthetic key, bucket and workload identity")
    if store.q("SELECT 1 FROM submissions WHERE task<>? AND status IN ('queued','assigned') LIMIT 1", (TASK,)):
        raise ValueError("Other scoring work is pending; retry another time")
    if not store.q("SELECT 1 FROM submissions WHERE task=? AND status='queued' LIMIT 1", (TASK,)):
        raise ValueError("Queue the synthetic smoke submission first")
    if vm._project() != PROJECT:
        raise ValueError("Run from the BMB hub project")
    # A fixed name prevents concurrent attempts; never replace or stop any VM.
    url = f"{vm.API}/projects/{PROJECT}/zones/{ZONE}/instances"
    name = "bmb-enable-v6-synthetic-canary"
    if vm._call("GET", f"{url}/{name}").get("error", {}).get("code") != 404:
        raise ValueError("Cannot confirm the synthetic VM name is free; nothing changed")
    body = vm.instance_body(name, ZONE, "FLEX_START", PROJECT, conf, {**expected, "BMB_NODE_ID": node})
    body["scheduling"]["maxRunDuration"] = {"seconds": "3600"}
    op = vm._call("POST", url, body)
    if "error" in op or not op.get("name"):
        raise ValueError("Compute did not acknowledge the synthetic VM request")
    return {"operation": op["name"], "zone": ZONE, "instance": name, "state": "requested"}
