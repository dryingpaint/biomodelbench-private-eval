"""Operator-only initial placement callback for tools.enable_handoff.run.

There is deliberately no default authority, transport, CLI, cleanup or retry.
Only an independently approved implementation of BOTH interfaces may be used.
All calls must be deadline-bounded; a lost response consumes the attempt.
"""

import json
import re
import time
from typing import NamedTuple

from bmb_eval import enable_lanes as lanes, enable_shared as e, sealed_launcher as vm
from tools import enable_handoff as handoff

SOURCE = "0c476047594679963d8639f250d5460c294c11cc"
IMAGE = "sha256:b329369fd9952af94bc91c31886da3fb2c44c8744440e198bdf045b8fbe1a1ac"
PROOF = "86ffdd4379ac108116b60c67f554a15fa870980755f94c0309ac174cbf6cb3c6"
# Review fence independent of plan generation. Only four per-cut values vary.
# Pins include the image, Enable pointers, TDX, H100, secure boot, restricted
# network, workload account, duration, disk, tmpfs, idle policy and metadata.
_TEMPLATES = {
    "us-central1-a": "c4603b275141d53094084abf355b96b6dc64ad2c7a5e4a822d6e2f5dfc17cf84",
    "us-east5-a": "1cc1255020e02bc04511991a995407d5cae062da1b9806f46d6349a7e2721e5f",
    "europe-west4-c": "95b63bfd5a857d90144a483fc0bebd4c594d4a2c5ca91f83c9ea98ba0888e013",
}
ZONES = tuple(_TEMPLATES)
# One shared horizon, not five serial 20-minute Flex waits. The first worker
# may retire at 2700 idle seconds. Leave margin for the Hub's final checks.
_WAVE_SECONDS = 1200
_STOP = "Enable placement unconfirmed. Keep claims held; reconcile, never replay."


class Scope(NamedTuple):
    request: handoff.Request
    completion: handoff.Completion
    project: str
    anchor: str
    task: str
    inventory_zones: tuple
    plan_sha256: str
    provenance_sha256: str
    ready_by: int


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _reviewed(r, plan):
    config = handoff._validate(r)
    _require((handoff.SOURCE, handoff.DIGEST, handoff.PROOF) == (SOURCE, IMAGE, PROOF))
    _require(config["source"] == SOURCE and config["digest"] == IMAGE)
    _require((e.PROJECT, e.NODE, e.TASK) == (
        "biomodelbench", "node_0fa3c7695885", "he_cell_protein_v1",
    ))
    _require(vm.API == "https://compute.googleapis.com/compute/v1")
    _require(tuple(dict.fromkeys(zone for zone, _ in vm.PLACES)) == ZONES)
    _require(type(plan) is list and len(plan) == 5)
    specs = lanes._loads(json.dumps(plan, allow_nan=False))
    for i, zone in enumerate(r.zones):
        _require(zone in ZONES and (zone, "FLEX_START") in vm.PLACES)
        spec = specs[i]
        _require(set(spec) == {"lane", "project", "zone", "body"} and spec["zone"] == zone
                 and type(spec["lane"]) is int and spec["lane"] == i and spec["project"] == e.PROJECT)
        # Compare every field, even if plan() itself or the process environment changes.
        body = json.loads(json.dumps(spec["body"]))
        _require(body["name"] == f"bmb-enable-v7-{r.ticket}-{i}")
        body["name"] = "NAME"
        fields = {
            "tee-env-BMB_ENABLE_POOL": (r.config, "POOL"),
            "tee-env-BMB_SCORER_GENERATION": (r.ticket, "TICKET"),
            "tee-env-BMB_ENABLE_LANE": (str(i), "LANE"),
        }
        for item in body["metadata"]["items"]:
            if item["key"] in fields:
                expected, placeholder = fields.pop(item["key"])
                _require(item["value"] == expected)
                item["value"] = placeholder
        _require(not fields and lanes.digest(body) == _TEMPLATES[zone])
    return specs, tuple(config["boots"])


def _operation(op, spec):
    """Accept only a normalized first-party insert receipt for this exact target."""
    _require(type(op) is dict and set(op) in (
        set("id name selfLink zone operationType targetLink targetId status".split()),
        set("id name selfLink zone operationType targetLink status".split()),
    ))
    _require(vm._enable_id(op["id"]) and type(op["name"]) is str
             and re.fullmatch("[a-zA-Z0-9_-]{1,128}", op["name"]))
    zone = f"{vm.API}/projects/{e.PROJECT}/zones/{spec['zone']}"
    _require(op["zone"] == zone and op["operationType"] == "insert"
             and op["targetLink"] == zone + "/instances/" + spec["body"]["name"]
             and op["selfLink"] == zone + "/operations/" + op["name"])
    _require(op["status"] in ("PENDING", "RUNNING", "DONE"))
    if "targetId" in op or op["status"] == "DONE":
        _require(vm._enable_id(op.get("targetId")))
    return op


class Placement:
    """Construct once immediately before handoff.run and pass as place_once.

    authority.approved_zones(request, completion) returns the independently
    approved five-zone tuple (never defaulted from a capacity search).
    authority.reserve(scope) must independently verify exact signed provenance,
    owner receipt, protected ledger, Hub hold, fresh IDs, isolation, capacity,
    cost and expiry. Atomically and permanently consume this ticket AND boots
    before returning a nonzero 32-hex fence. No reissue, including on timeout.
    current(scope, fence) must freshly confirm the same exclusive authority,
    including the unchanged zones and plan, through every transport operation.
    All providers MUST bound calls by scope.ready_by (exclusive UTC), or their
    own earlier independent expiry. Never restart the clock per lane. Capacity
    and cost clearance must cover outstanding requests even after a lost reply;
    late arrivals require reconciliation, not another attempt or cleanup.
    ready(scope, fence, identities) must independently verify current physical
    attestation and readiness for all five ordered (boot, VM id, operation id)
    triples, not infer success from provisioning. Both return literal True.

    Transport calls receive (scope, fence, ...). inventory() gives complete,
    unpaginated normalized Enable-only inventory across ALL approved zones,
    including legacy/foreign generations and stopped instances, plus all pending
    operations. body_sha256 must be independently verified against effective VM
    settings, NOT echoed from submit. insert(lane, zone, canonical_body_bytes)
    must atomically enforce the current fence and empty target, journal before
    dispatch, and never auto-retry. observe(zone, operation_name) is a bounded,
    read-only completion check. Both return normalized insert records; transport
    must reject ambiguous/errors before normalization. No supplied URL followed.
    """

    def __init__(self, authority, transport):
        self.authority = authority
        self.transport = transport
        # Anchor before Hub polling/verification, not after entering the callback:
        # a clock step across the final pre-placement guard must not be rebased.
        self._origin = time.time(), time.monotonic()

    def __call__(self, request, completion, plan):
        try:
            return self._place(request, completion, plan)
        except Exception:
            raise ValueError(_STOP) from None  # Suppress transport errors and payloads.

    @staticmethod
    def interfaces(a, t):
        return getattr(a, "reserve", None), getattr(t, "insert", None)

    def _place(self, r, c, plan):
        wall0, mono0 = self._origin
        prior, previous_tick = time.time(), time.monotonic()
        _require(prior >= wall0 and previous_tick >= mono0
                 and abs((previous_tick - mono0) - (prior - wall0)) < 3)
        entry_offset = previous_tick - prior
        end_tick = previous_tick + _WAVE_SECONDS
        a, t = self.authority, self.transport
        reserve, insert = self.interfaces(a, t)
        _require(all(map(callable, (a.approved_zones, reserve, a.current, a.ready,
                                    t.inventory, insert, t.observe))))
        specs, boots = _reviewed(r, plan)
        scope = Scope(r, c, e.PROJECT, e.NODE, e.TASK, ZONES, lanes.digest(specs), PROOF,
                      min(r.expires_at, int(prior) + _WAVE_SECONDS))

        def check(*, admission=False):
            nonlocal prior, previous_tick
            now, tick = time.time(), time.monotonic()
            elapsed = wall0 + (tick - mono0)
            _require(r.armed_at <= prior <= now < scope.ready_by and previous_tick <= tick < end_tick
                     and elapsed < scope.ready_by and abs(elapsed - now) < 3
                     and abs(tick - entry_offset - now) < 3)
            prior, previous_tick = now, tick
            handoff._receipt(r, c, now, admission=admission)
            if admission:
                _require(elapsed < r.armed_at + 900 and elapsed <= c.verified_at + 120)
            _require(type(plan) is list and lanes.digest(plan) == scope.plan_sha256)

        check(admission=True)
        approved = a.approved_zones(r, c)
        _require(type(approved) is tuple and all(type(z) is str for z in approved)
                 and approved == r.zones)
        check(admission=True)
        fence = reserve(scope)
        check(admission=True)
        _require(type(fence) is str and re.fullmatch("[0-9a-f]{32}", fence) and fence != "0" * 32)

        def guard(*, admission=False):
            check(admission=admission)
            _require(a.current(scope, fence) is True)
            check(admission=admission)

        def call(fn, *args, admission=False, confirm_admission=False):
            guard(admission=admission)
            # A subsequent authority callback must not rewrite a prior response.
            result = lanes._loads(json.dumps(fn(scope, fence, *args), allow_nan=False))
            guard(admission=confirm_admission)
            return result

        return self._dispatch(specs, boots, call, insert)

    def _dispatch(self, specs, boots, call, insert):
        a, t = self.authority, self.transport
        inventory = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                         zones={z: [] for z in ZONES}, pending=[])
        receipts = []
        operations = set()
        for spec, boot in zip(specs, boots, strict=True):
            _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
            body, zone = spec["body"], spec["zone"]
            payload = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
            first = _operation(call(insert, spec["lane"], zone, payload,
                                    admission=not receipts), spec)
            _require(first["selfLink"] not in operations)
            operations.add(first["selfLink"])
            op = first
            if first["status"] != "DONE":
                op = _operation(call(t.observe, zone, first["name"]), spec)
                _require(all(op.get(k) == v for k, v in first.items() if k != "status"))
            _require(op["status"] == "DONE")
            _require(all(op["targetId"] != ident and op["id"] != oid
                         for _, ident, oid in receipts))
            receipts.append((boot, op["targetId"], op["id"]))
            inventory["zones"][zone].append(dict(
                name=body["name"], id=op["targetId"], status="RUNNING", body_sha256=lanes.digest(body),
            ))
        _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
        _require(call(a.ready, tuple(receipts)) is True)
        _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
        return boots
