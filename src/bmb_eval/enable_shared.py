"""Opt-in compute routing for the existing Enable enrollment. No cloud IAM or storage writes."""
import hashlib
import json

TASK = "he_cell_protein_v1"
NODE = "node_0fa3c7695885"
NS = "84532079b7f86fc5"
PROJECT = "biomodelbench"
DIGEST = "sha256:34b18861fe731d994b4efc88ea82040154ce7209674bb9e7701785ce52e8d518"
SETTING = "sealed_pilot:" + TASK
HISTORY = "sealed_pilot_digest:" + TASK + ":" + DIGEST
ISOLATION = {"task": TASK, "namespace": NS}
RING = "bmb-s-" + NS
POINTERS = {"digest": DIGEST, "POOL": RING, "PROVIDER_ID": "attestation",
            "PROVIDER_PROJECT_NUMBER": "599875669868",
            "KEY": f"projects/enable-biomodelbench/locations/us-central1/keyRings/{RING}/cryptoKeys/data",
            "BUCKET": "gs://enable-biomodelbench-" + RING}
RELEASE = {"pilot_task": TASK, "bundle_format": 3, "digest": DIGEST,
           "image": "us-central1-docker.pkg.dev/biomodelbench/bmb/sealed-node@" + DIGEST,
           "workload_sa": "bmb-cs-workload@biomodelbench.iam.gserviceaccount.com",
           "source": "https://github.com/dryingpaint/biomodelbench-private-eval@fe5ea8c61cfa79d6bbb6813c4ec3c72bb59ad2c8",
           "hardware": "NVIDIA H100", "gpu_preview": True}
INTAKE = dict(RELEASE, upload_only=True, pilot_project=None)
ACTIVE = dict(RELEASE, shared_enable_v6=True, pilot_project=PROJECT)
V7_PACKAGE_SHA256 = "daea50597cb964184d67bcb9dc2063b859ea5ca3e3df5cbf6fa7d7b6231f6b86"


def reviewed_enrollment(rows):
    """The offer can be v7 while the sealed worker still serves the approved v6."""
    if len(rows) != 1:
        return False
    version, files = rows[0]
    if version == 6:
        return True
    if version != 7:
        return False
    try:
        canonical = json.dumps(json.loads(files), sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        return False
    return hashlib.sha256(canonical.encode()).hexdigest() == V7_PACKAGE_SHA256


def matches(node, pointers, conf):
    return node == NODE and pointers == POINTERS and conf == ACTIVE


def set_mode(store, mode):
    """Compare and swap exactly one hub setting; never rewrite approval history or data pointers."""
    if mode not in ("check", "activate", "pause"):
        raise ValueError("Unknown routing mode")
    with store.tx() as db:
        def setting(key):
            row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            return json.loads(row[0]) if row else None

        current = setting(SETTING)
        if mode == "pause" and current == ACTIVE:
            db.execute("UPDATE settings SET value=? WHERE key=?", (json.dumps(INTAKE), SETTING))
            return "upload only"
        bindings = db.execute("SELECT node_id,task FROM node_tasks WHERE node_id=? OR task=?", (NODE,TASK)).fetchall()
        ptr = db.execute("SELECT confidential FROM nodes WHERE id=?", (NODE,)).fetchone()
        versions = db.execute("SELECT version,files FROM enrollments WHERE task=? AND used_by=? AND extra=0",
                              (TASK,NODE)).fetchall()
        if not (current in (INTAKE, ACTIVE) and setting(HISTORY) == INTAKE
                and setting("sealed_isolation:" + NODE) == ISOLATION and bindings == [(NODE,TASK)]
                and reviewed_enrollment(versions) and ptr and ptr[0] and json.loads(ptr[0]) == POINTERS):
            raise ValueError("Enable binding, release or provider metadata changed; nothing updated")
        if mode != "check":
            current = ACTIVE if mode == "activate" else INTAKE
            db.execute("UPDATE settings SET value=? WHERE key=?", (json.dumps(current), SETTING))
    return "shared scoring enabled" if current == ACTIVE else "upload only"


def other_work(store):
    return bool(store.q(
        "SELECT 1 FROM submissions s "
        "JOIN node_tasks t ON t.task = s.task "
        "JOIN nodes n ON n.id = t.node_id "
        "WHERE s.task<>? AND s.status IN ('queued','assigned') "
        "AND n.confidential IS NOT NULL LIMIT 1",
        (TASK,), one=True))
