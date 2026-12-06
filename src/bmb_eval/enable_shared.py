"""Opt-in compute routing for the existing Enable v6 enrollment. No cloud IAM or storage writes."""
import json

TASK = "he_cell_protein_v1"
NODE = "node_0fa3c7695885"
NS = "84532079b7f86fc5"
PROJECT = "biomodelbench"
DIGEST = "sha256:513fdd47a2b023333180bc7cfeb69fc31cb8af3d5c43edfecdb3ce06ff8aef91"
SETTING = "sealed_pilot:" + TASK
HISTORY = "sealed_pilot_digest:" + TASK + ":" + DIGEST
ISOLATION = {"task": TASK, "namespace": NS}
RING = "bmb-s-" + NS
POINTERS = {"digest": DIGEST, "POOL": RING, "PROVIDER_ID": "attestation",
            "PROVIDER_PROJECT_NUMBER": "599875669868",
            "KEY": f"projects/enable-biomodelbench/locations/us-central1/keyRings/{RING}/cryptoKeys/data",
            "BUCKET": "gs://enable-biomodelbench-" + RING}
RELEASE = {"pilot_task": TASK, "bundle_format": 2, "digest": DIGEST,
           "image": "us-central1-docker.pkg.dev/biomodelbench/bmb/sealed-node@" + DIGEST,
           "workload_sa": "bmb-cs-workload@biomodelbench.iam.gserviceaccount.com",
           "source": "https://github.com/dryingpaint/biomodelbench-private-eval@18695ed04e2d2688f7e14e21f21b5ea3405769f3",
           "hardware": "NVIDIA H100", "gpu_preview": True}
INTAKE = dict(RELEASE, upload_only=True, pilot_project=None)
ACTIVE = dict(RELEASE, shared_enable_v6=True, pilot_project=PROJECT)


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
        versions = db.execute("SELECT version FROM enrollments WHERE task=? AND used_by=? AND extra=0",
                              (TASK,NODE)).fetchall()
        if not (current in (INTAKE, ACTIVE) and setting(HISTORY) == INTAKE
                and setting("sealed_isolation:" + NODE) == ISOLATION and bindings == [(NODE,TASK)]
                and versions == [(6,)] and ptr and ptr[0] and json.loads(ptr[0]) == POINTERS):
            raise ValueError("Enable v6 binding, release or provider metadata changed; nothing updated")
        if mode != "check":
            current = ACTIVE if mode == "activate" else INTAKE
            db.execute("UPDATE settings SET value=? WHERE key=?", (json.dumps(current), SETTING))
    return "shared scoring enabled" if current == ACTIVE else "upload only"


def other_work(store):
    return bool(store.q("SELECT 1 FROM submissions WHERE task<>? AND status IN ('queued','assigned') LIMIT 1",
                        (TASK,), one=True))
