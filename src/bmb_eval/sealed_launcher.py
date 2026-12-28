"""Start sealed nodes on demand (runs inside the hub, `bmb-hub serve --launch-sealed`).

A sealed node (Confidential Space VM, one H100) exits when idle and its VM
stops. When jobs are queued for a sealed node's tasks and the node hasn't
checked in recently, the hub creates its VM again.

Confidential a3-highgpu-1g VMs come only as Flex-start or Spot (no on-demand).
Flex-start comes first: the request waits for capacity (up to
`FLEX_WAIT_S`), and once running the VM isn't preempted (up to
`MAX_RUN_S`). Spot is the fallback; if it's reclaimed mid-job, the hub hands
the job out again and the node, restarted, drops what it lost. Attempts
rotate through `PLACES`, starting after the last place tried.
The VM gets the provider's (non-secret) pointers and the approved image; it
has no logs (production Confidential Space image).

Uses the hub VM's service account through the metadata server; it needs
roles/compute.instanceAdmin.v1 and roles/iam.serviceAccountUser on the
sealed workload account (deploy/gcp/hub-setup.sh grants both).
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request

from . import enable_shared

PLACES = [  # where a3-highgpu-1g Confidential VMs exist: Flex-start first, then Spot
    ("us-central1-a", "FLEX_START"), ("us-east5-a", "FLEX_START"), ("europe-west4-c", "FLEX_START"),
    ("us-central1-a", "SPOT"), ("us-east5-a", "SPOT"), ("europe-west4-c", "SPOT"),
]
OFFLINE_S = 180          # node silent this long = not running
COOLDOWN_S = 20 * 60     # after a launch, give the VM this long to boot and check in
RETRY_S = 5 * 60         # after a failed launch (no capacity anywhere), try again this soon
FLEX_WAIT_S = 20 * 60    # how long a Flex-start request waits for capacity
MAX_RUN_S = 3 * 24 * 3600   # Flex-start VMs end after this (the node normally exits when idle)
LIVE = ("PROVISIONING", "STAGING", "RUNNING", "PENDING", "REPAIRING")
TMPFS_BYTES = 32 << 30
STREAM_TMPFS_BYTES = 96 << 30   # ceiling, not a reservation; only for the opt-in image
STREAM_IDLE_EXIT_S = 2700
API = "https://compute.googleapis.com/compute/v1"


def _token() -> str:
    req = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())["access_token"]


def _project() -> str:
    req = urllib.request.Request("http://metadata.google.internal/computeMetadata/v1/project/project-id",
                                 headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read().decode()


def _call(method: str, url: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": f"Bearer {_token()}",
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return {"error": json.loads(e.read() or b"{}").get("error", {"code": e.code})}


def _wait(op: dict, timeout: float = 300) -> dict:
    """Follow a zonal operation until DONE; returns its final state."""
    deadline = time.time() + timeout
    while op.get("status") != "DONE" and "error" not in op and time.time() < deadline:
        time.sleep(5)
        op = _call("GET", op["selfLink"])
    return op


def instance_name(node_id: str) -> str:
    return "bmb-sealed-" + node_id.replace("_", "-").lower()


def network_interface(project: str, zone: str, network: str | None) -> dict:
    """With `network` (deploy/confidential/network.sh makes it: a VPC of that name with a subnet
    of the same name in each region), the VM has no public address and that network's firewall
    lets it reach only the hub and Google's APIs. Without one: the project's default network
    and a public address, which is how the VM reaches anything there."""
    if not network:
        return {"network": "global/networks/default",
                "accessConfigs": [{"type": "ONE_TO_ONE_NAT", "name": "External NAT"}]}
    region = zone.rsplit("-", 1)[0]
    return {"network": f"projects/{project}/global/networks/{network}",
            "subnetwork": f"projects/{project}/regions/{region}/subnetworks/{network}"}


def _stream_idle_exit_s() -> int:
    try:
        value = int(os.environ.get("BMB_STREAM_IDLE_EXIT_S", STREAM_IDLE_EXIT_S))
    except ValueError:
        return STREAM_IDLE_EXIT_S
    return value if value > 0 else STREAM_IDLE_EXIT_S


def instance_body(name: str, zone: str, model: str, project: str, conf: dict, pointers: dict,
                  network: str | None = None) -> dict:
    streaming = conf.get("bundle_format") in (2, 3)
    meta = {"tee-image-reference": conf["image"], "tee-restart-policy": "Never",
            "tee-install-gpu-driver": "true",
            "tee-mount": "type=tmpfs,source=tmpfs,destination=/run/tmp,size=" +
                         str(STREAM_TMPFS_BYTES if streaming else TMPFS_BYTES),
            **{f"tee-env-{k}": v for k, v in pointers.items() if k not in ("digest", "signing_key", "BMB_IDLE_EXIT_S")},
            # Where the release signatures are, for providers whose rule trusts the release key.
            **({"tee-signed-image-repos": conf["signed_repo"]} if conf.get("signed_repo") else {})}
    if streaming:
        meta["tee-env-BMB_IDLE_EXIT_S"] = str(_stream_idle_exit_s())
    sched = {"onHostMaintenance": "TERMINATE", "provisioningModel": model, "automaticRestart": False,
             "instanceTerminationAction": "DELETE"}
    extra = {}
    if model == "FLEX_START":
        sched["maxRunDuration"] = {"seconds": str(MAX_RUN_S)}
        extra["params"] = {"requestValidForDuration": {"seconds": str(FLEX_WAIT_S)}}
    # Google's stable image, also for H100s: its attestation reports the GPU's confidential mode.
    # The GPU preview family (confidential-space-preview-cgpu, last built 2025-07) stopped
    # attesting (Nov 2026: "VerifyAttestation ... attestation failed: possibly an incorrect
    # Confidential Space configuration"), so its VMs never reach a provider's key. Providers'
    # key rules accept STABLE images (attestation_condition), so no provider has to act.
    family = "confidential-space"
    return {
        "name": name, "machineType": f"zones/{zone}/machineTypes/a3-highgpu-1g",
        "confidentialInstanceConfig": {"confidentialInstanceType": "TDX"},
        "scheduling": sched,
        "shieldedInstanceConfig": {"enableSecureBoot": True},
        "disks": [{"boot": True, "autoDelete": True, "initializeParams": {
            "sourceImage": f"projects/confidential-space-images/global/images/family/{family}",
            "diskSizeGb": "300", "diskType": f"zones/{zone}/diskTypes/pd-balanced"}}],
        "networkInterfaces": [network_interface(project, zone, network)],
        "serviceAccounts": [{"email": conf["workload_sa"],
                             "scopes": ["https://www.googleapis.com/auth/cloud-platform"]}],
        "metadata": {"items": [{"key": k, "value": v} for k, v in meta.items()]},
        "labels": {"bmb-role": "sealed-node", **({"bmb-pilot-node": pointers["BMB_NODE_ID"]}
                   if conf.get("pilot_task") else {})},
        **extra,
    }


def _enable_probe(url: str, *, rejected: dict | None = None) -> dict | None:
    """Verify a shared Enable instance, or its absence, without blocking other launches."""
    try:
        instance = _call("GET", url)
    except (OSError, ValueError):
        return None
    if not isinstance(instance, dict):
        return None
    if "error" in instance:
        error = instance["error"]
        if (len(instance) == 1 and isinstance(error, dict)
                and type(error.get("code")) is int and error["code"] == 404):
            return instance
        return None
    labels = instance.get("labels")
    ident = instance.get("id")
    if (not isinstance(labels, dict) or labels.get("bmb-role") != "sealed-node"
            or labels.get("bmb-pilot-node") != enable_shared.NODE
            or not isinstance(ident, str) or not ident.isascii() or not ident.isdecimal()):
        return None
    if rejected is not None:
        if rejected.get("targetId") != ident or instance.get("status") not in ("TERMINATED", "STOPPED"):
            return None
    elif instance.get("status") not in (*LIVE, "TERMINATED", "STOPPED"):
        return None
    return instance


def launch(node_id: str, pointers: dict, conf: dict, project: str | None = None,
           start_at: int = 0, network: str | None = None) -> dict:
    """(Re)create a sealed node's VM wherever there's capacity, trying PLACES from
    `start_at`. Returns {zone, model, place} or {error}, or {state: "waiting"} if
    a VM (or a Flex-start request still waiting for capacity) already exists.
    `network` (the hub's `confidential-network` setting) is the restricted network in the
    hub's own project; VMs in another project (a dedicated pilot) keep that project's own."""
    if conf.get("upload_only"):
        return {"error": "Upload only: evaluation compute is disabled."}
    shared = False
    if conf.get("pilot_task"):
        assigned = conf.get("pilot_project")
        host = _project()
        shared = host == enable_shared.PROJECT and enable_shared.matches(node_id, pointers, conf)
        if (not assigned or (assigned == host and not shared) or
                (conf.get("shared_enable_v6") and not shared) or (project and project != assigned)):
            return {"error": "Dedicated pilot compute is not configured; shared GPU capacity was not used."}
        project = assigned
    if network and project and project != _project():
        network = None
    project = project or _project()
    name = instance_name(node_id)
    errors = []
    for zone in dict.fromkeys(z for z, _ in PLACES):
        url = f"{API}/projects/{project}/zones/{zone}/instances/{name}"
        inst = _enable_probe(url) if shared else _call("GET", url)
        if shared and inst is None:
            # Preserve the cursor across cooldowns while a prior insert stops.
            return {"error": "Enable VM has not stopped or its state is unconfirmed.",
                    "place": (start_at - 1) % len(PLACES)}
        if conf.get("pilot_task") and inst.get("error", {}).get("code") != 404:
            if (inst.get("labels", {}).get("bmb-pilot-node") != node_id or
                    inst.get("status") not in (*LIVE, "TERMINATED", "STOPPED", "SUSPENDED")):
                return {"error": "Could not confirm pilot VM ownership; nothing was replaced."}
        if inst.get("status") in LIVE:
            return {"state": "waiting", "zone": zone, "status": inst["status"]}
        if "error" not in inst:                            # a stopped copy: replace it
            _wait(_call("DELETE", f"{API}/projects/{project}/zones/{zone}/instances/{name}"))
    order = PLACES[start_at % len(PLACES):] + PLACES[:start_at % len(PLACES)]
    last = start_at % len(PLACES)
    for zone, model in order:
        last = PLACES.index((zone, model))
        op = _call("POST", f"{API}/projects/{project}/zones/{zone}/instances",
                   instance_body(name, zone, model, project, conf, {**pointers, "BMB_NODE_ID": node_id},
                                 network))
        op = _wait(op)
        if shared and (not isinstance(op, dict) or op.get("status") != "DONE"
                       or ("error" in op and not op["error"])):
            return {"error": "Enable insert result unconfirmed; check VM before retry.", "place": last}
        err = op.get("error")
        if not err:
            return {"zone": zone, "model": model, "name": name, "place": PLACES.index((zone, model))}
        # Some rejected inserts briefly leave a STOPPING VM. Keep the original
        # error and cursor instead of restarting every retry in the same region.
        if shared:
            codes = err.get("errors") if isinstance(err, dict) else None
            retryable = ("QUOTA_EXCEEDED", "STOCKOUT", "ZONE_RESOURCE_POOL_EXHAUSTED",
                         "ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS")
            if not (op.get("operationType") == "insert" and isinstance(codes, list) and codes
                    and all(isinstance(e, dict) and e.get("code") in retryable for e in codes)):
                return {"error": "Enable insert failed with a non-capacity or unknown error.", "place": last}
            msg = codes[0]["code"]
        else:
            msg = json.dumps(err)[:300]
        errors.append(f"{zone}/{model}: {msg}")
        # A failed create can leave a stopped instance that still holds GPU quota:
        # remove it before trying the next place.
        instance_url = f"{API}/projects/{project}/zones/{zone}/instances/{name}"
        if conf.get("pilot_task"):
            if shared:
                existing = _enable_probe(instance_url, rejected=op)
                if existing is None:
                    return {"error": errors + ["Enable cleanup unconfirmed."], "place": last}
            else:
                existing = _call("GET", instance_url)
            if existing.get("error", {}).get("code") != 404:
                if (existing.get("labels", {}).get("bmb-pilot-node") != node_id
                        or existing.get("status") not in ("TERMINATED","STOPPED","SUSPENDED")):
                    return {"error": "Pilot VM name is occupied or its state could not be verified. Stopped."}
                _wait(_call("DELETE", instance_url))
        else:
            _wait(_call("DELETE", instance_url))
        if not any(k in msg for k in ("QUOTA", "Quota", "STOCKOUT", "stockout", "unavailable",
                                      "does not have enough resources", "ZONE_RESOURCE_POOL_EXHAUSTED")):
            break                                         # not a capacity problem: don't spray zones
    return {"error": errors, "place": last}


def remove_stopped(store, now: float | None = None, project: str | None = None) -> int:
    """Delete the VMs of sealed nodes that exited (idle, done or refused). A stopped VM
    keeps its 300 GB boot disk, which counts against the region's SSD quota, so a few
    of them block every other sealed node from starting. The disk holds only cached
    model files; the node's state is in the provider's bucket."""
    now = now or time.time()
    n = 0
    for (nid,) in store.q("SELECT id FROM nodes WHERE confidential IS NOT NULL AND "
                          "(last_seen IS NULL OR last_seen < ?)", (now - OFFLINE_S,)):
        rec = store.setting(f"sealed_launch:{nid}") or {}
        if not rec.get("zone") or rec.get("removed") or now - rec.get("at", 0) < COOLDOWN_S:
            continue
        isolated = store.setting("sealed_isolation:"+nid)
        if nid == enable_shared.NODE and isolated != enable_shared.ISOLATION:
            continue
        if isolated:
            target = rec.get("pilot_project")
            shared = (target == enable_shared.PROJECT and nid == enable_shared.NODE
                      and isolated == enable_shared.ISOLATION and rec.get("shared_enable_v6") is True
                      and rec["zone"] in {z for z, _ in PLACES})
            if not target or (target == _project() and not shared):
                continue
        else:
            target = project or _project()
        url = f"{API}/projects/{target}/zones/{rec['zone']}/instances/{instance_name(nid)}"
        inst = _call("GET", url)
        status = inst.get("status")
        if status in LIVE or (not status and inst.get("error", {}).get("code") != 404):
            continue                                   # running, or the API call failed: later
        if status:                                     # TERMINATED, STOPPED, SUSPENDED...
            if isolated and (inst.get("labels", {}).get("bmb-pilot-node") != nid or
                             status not in ("TERMINATED","STOPPED","SUSPENDED")):
                continue
            _wait(_call("DELETE", url))
            n += 1
        store.set_setting(f"sealed_launch:{nid}", {**rec, "removed": now})
    return n


def reclaim(store, now: float | None = None) -> int:
    """Jobs held by a sealed node that has gone silent (its VM was preempted or
    died): back to the queue, so they run again when the node restarts."""
    now = now or time.time()
    n = 0
    for (nid,) in store.q("SELECT id FROM nodes WHERE confidential IS NOT NULL AND "
                          "(last_seen IS NULL OR last_seen < ?)", (now - OFFLINE_S,)):
        held = store.q("SELECT COUNT(*) FROM submissions WHERE node_id=? AND status='assigned'",
                       (nid,), one=True)[0]
        if held:
            store.q("UPDATE submissions SET status='queued', node_id=NULL "
                    "WHERE node_id=? AND status='assigned'", (nid,))
            n += held
    return n


def default_image(store, pointers) -> dict | None:
    """The shared image a provider's rule accepts. A rule that trusts BioModelBench's release
    key (`signing_key` in the node's pointers) accepts the current release if it is signed with
    that key; a rule that pins a digest gets the image published under that digest. Publishing
    a release therefore never locks a provider out: those who pinned keep their version."""
    conf = store.setting("confidential")
    if not conf:
        return conf
    key = pointers.get("signing_key")
    if pointers.get("digest") == conf.get("digest") or (key and key == conf.get("signing_key")):
        return conf
    return store.setting("confidential_image:" + pointers.get("digest", "")) or conf


def approved_image(store, pointers, node_id):
    """Only explicitly isolated nodes use a pilot image. All other routing stays unchanged."""
    isolated = store.setting("sealed_isolation:"+node_id)
    if node_id == enable_shared.NODE and isolated != enable_shared.ISOLATION:
        raise ValueError("Enable node no longer has its original isolated enrollment.")
    if not isolated:
        return default_image(store, pointers)
    current = store.setting("sealed_pilot:" + isolated["task"]) or {}
    if current.get("upload_only"):
        raise ValueError("Upload only: evaluation compute is disabled.")
    wanted = pointers.get("digest","")
    history = store.setting("sealed_pilot_digest:"+isolated["task"]+":"+wanted)
    if current.get("shared_enable_v6"):
        if (isolated != enable_shared.ISOLATION or history != enable_shared.INTAKE
                or not enable_shared.matches(node_id, pointers, current)
                or store.q("SELECT node_id,task FROM node_tasks WHERE node_id=? OR task=?",
                           (node_id, enable_shared.TASK)) != [(node_id, enable_shared.TASK)]
                or not enable_shared.reviewed_enrollment(store.q(
                    "SELECT version,files FROM enrollments WHERE task=? AND used_by=? AND extra=0",
                    (enable_shared.TASK, node_id)))):
            raise ValueError("Shared dispatch requires the original Enable binding and a reviewed release.")
        if enable_shared.other_work(store):
            raise ValueError("Other scoring work is waiting or running; defer Enable launch.")
        return current
    if history and history["digest"] == wanted and history["pilot_task"]==isolated["task"]:
        return history
    raise ValueError("no registered image matches the provider-approved digest; reapprove before launch")


def due(store, now: float | None = None, digest: str | None = None) -> list[tuple[str, dict]]:
    """Sealed nodes with queued work that are offline and not launched recently.
    A node that refused work (e.g. its self-test failed) on the current image
    isn't relaunched: it would only refuse again, on an H100, every cooldown."""
    now = now or time.time()
    out = []
    for nid, seen, ptr, st in store.q("SELECT id, last_seen, confidential, status FROM nodes "
                                      "WHERE confidential IS NOT NULL"):
        queued = store.q("SELECT COUNT(*) FROM submissions s JOIN node_tasks t ON t.task = s.task "
                         "WHERE t.node_id=? AND s.status='queued'", (nid,), one=True)[0]
        rec = store.setting(f"sealed_launch:{nid}") or {}
        wait = RETRY_S if rec.get("error") else COOLDOWN_S
        isolated = store.setting("sealed_isolation:"+nid)
        if isolated:
            current = store.setting("sealed_pilot:" + isolated["task"]) or {}
            if current.get("upload_only") or (current.get("shared_enable_v6") and enable_shared.other_work(store)):
                continue
        desired = (json.loads(ptr).get("digest") if isolated
                   else (default_image(store, json.loads(ptr)) or {}).get("digest", digest))
        # It refused work after its last launch on this same image: it would only refuse again.
        refused = json.loads(st or "{}").get("refused")
        if (refused and desired and rec.get("digest") == desired
                and refused.get("at", 0) >= rec.get("at", 0) - COOLDOWN_S):
            continue
        if queued and (not seen or now - seen > OFFLINE_S) and now - rec.get("at", 0) > wait:
            out.append((nid, json.loads(ptr)))
    return out


def loop(store, every_s: int = 60) -> threading.Thread:
    def run():
        while True:
            try:
                conf = store.setting("confidential")
                if conf:
                    reclaim(store)
                    remove_stopped(store)
                for nid, ptr in (due(store, digest=conf.get("digest")) if conf else []):
                    prev = store.setting(f"sealed_launch:{nid}") or {}
                    store.set_setting(f"sealed_launch:{nid}", {**prev, "at": time.time(), "state": "launching"})
                    # Reuse the place that last worked; after a failure, start after it.
                    start = prev.get("place", 0) + (1 if prev.get("error") else 0)
                    try:
                        selected = approved_image(store, ptr, nid)
                    except ValueError as e:
                        store.set_setting(f"sealed_launch:{nid}", {"at":time.time(),"error":str(e)})
                        continue
                    res = launch(nid, ptr, selected, start_at=start, network=store.setting("sealed_network"))
                    store.set_setting(f"sealed_launch:{nid}", {"at": time.time(), **res,
                                                               **({"shared_enable_v6":True} if selected.get("shared_enable_v6") else {}),
                                                               **({"pilot_project":selected.get("pilot_project")}
                                                                  if selected.get("pilot_task") else {}),
                                                               "digest": selected["digest"]})
            except Exception as e:              # never take the hub down
                store.set_setting("sealed_launch:last_error", {"at": time.time(), "error": repr(e)[:300]})
            time.sleep(every_s)
    t = threading.Thread(target=run, daemon=True, name="sealed-launcher")
    t.start()
    return t
