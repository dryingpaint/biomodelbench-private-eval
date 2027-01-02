"""Opt-in operator placement: overlap the five waits, never the submissions.

No transport, cloud API, automatic fallback or retry. All previous gates
apply. Only for an independently approved, jointly fenced initial window.
"""

import json

from bmb_eval import enable_lanes as lanes, enable_shared as e, sealed_launcher as vm
from tools.enable_place_once import Placement, ZONES, _operation, _require

_PROGRESS = ("PENDING", "RUNNING", "DONE")
# A Flex-start VM can be visible while it waits for capacity. This order
# applies only to the prefix; both final inventories still require RUNNING.
_POWER = ("PENDING", "PROVISIONING", "STAGING", "RUNNING")


def _advance(spec, prior, raw):
    op = _operation(raw, spec)
    _require(all(op.get(k) == v for k, v in prior.items() if k != "status"))
    _require(_PROGRESS.index(op["status"]) >= _PROGRESS.index(prior["status"]))
    return op


def _distinct(operations):
    for key in ("selfLink", "id", "targetId"):
        ids = [op[key] for op in operations if key in op]
        _require(len(ids) == len(set(ids)))


def _inventory():
    return dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                zones={z: [] for z in ZONES}, pending=[])


def _prefix(snapshot, specs, operations, seen):
    """Check *all* earlier accepted operations and any VM already visible."""
    rows = snapshot["accepted"]
    _require(type(rows) is list and len(rows) == len(operations) == len(seen))
    expected = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                    zones=list(ZONES), accepted=rows)
    _require(lanes.digest(snapshot) == lanes.digest(expected))
    for i, row in enumerate(rows):
        spec = specs[i]
        _require(type(row) is dict and set(row) == {"operation", "instance", "body_sha256"})
        _require(row["body_sha256"] == lanes.digest(spec["body"]))
        op = _advance(spec, operations[i], row["operation"])
        operations[i] = op
        instance = row["instance"]
        if instance is None:
            _require(seen[i] is None and op["status"] != "DONE")
            continue
        _require(type(instance) is dict and set(instance) == {"name", "id", "status", "zone"})
        _require(instance["name"] == spec["body"]["name"] and instance["zone"] == spec["zone"]
                 and vm._enable_id(instance["id"]) and instance["id"] == op.get("targetId")
                 and instance["status"] in _POWER
                 and not (instance["status"] == "PENDING" and op["status"] == "DONE"))
        if seen[i] is not None:
            _require(_POWER.index(instance["status"]) >= _POWER.index(seen[i]))
        seen[i] = instance["status"]
    _distinct(operations)
    return lanes.digest(snapshot)


class WavePlacement(Placement):
    """Reserve all five with one irreversible, exclusive authority decision.

    reserve_wave binds all resources, spend and recovery through any late
    arrival, without authorizing a second plan. wave_snapshot must reconcile
    every project-scoped Enable resource and operation across all zones,
    including pending and stopped instances, in a single consistent view.
    insert_wave must atomically recheck its exact supplied prefix digest,
    reservation, deadlines, eligibility and unused target, journal before
    issuing a single request and never automatically retry it.
    """

    @staticmethod
    def interfaces(a, t):
        if not callable(getattr(t, "wave_snapshot", None)):
            return None, None
        return getattr(a, "reserve_wave", None), getattr(t, "insert_wave", None)

    def _dispatch(self, specs, boots, call, insert):
        t = self.transport
        inventory = _inventory()
        _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
        operations, seen = [], []
        for spec in specs:
            prefix = _prefix(call(t.wave_snapshot), specs, operations, seen)
            payload = json.dumps(spec["body"], sort_keys=True, separators=(",", ":")).encode()
            first = _operation(call(insert, spec["lane"], spec["zone"], payload, prefix,
                                    admission=True, confirm_admission=True), spec)
            operations.append(first)
            seen.append(None)
            _distinct(operations)

        _prefix(call(t.wave_snapshot), specs, operations, seen)
        receipts = []
        for i, (spec, boot) in enumerate(zip(specs, boots, strict=True)):
            op = operations[i]
            zone, body = spec["zone"], spec["body"]
            if op["status"] != "DONE":
                op = _advance(spec, op, call(t.observe, zone, op["name"]))
                _require(op["status"] == "DONE")
                operations[i] = op
                _distinct(operations)
            receipts.append((boot, op["targetId"], op["id"]))
            inventory["zones"][zone].append(dict(
                name=body["name"], id=op["targetId"], status="RUNNING", body_sha256=lanes.digest(body),
            ))
        _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
        _require(call(self.authority.ready, tuple(receipts)) is True)
        _require(lanes.digest(call(t.inventory)) == lanes.digest(inventory))
        return boots
