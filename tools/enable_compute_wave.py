"""Supervised five-device placement. No CLI, credential lookup or recovery.

An exclusive independent reservation with a durable anti-replay fence must
span the watch and any late arrivals. Hub-side journal entries are only
additional interlocks. Nothing here grants permission or takes over a lease.
"""
import hashlib
import json
import os
import threading
import time
import uuid
from functools import wraps

from bmb_eval import enable_lanes as lanes, enable_placement as fleet, enable_shared as e
from tools import enable_compute_http as http, enable_compute_instance as machines
from tools import enable_compute_read as inventory, enable_compute_receipt as receipts
from tools import enable_delivery_review as witness, enable_handoff as handoff
from tools import enable_place_once as place, enable_place_wave as wave


_US = ("us-central1-a", "us-east5-a")
_SEAL = "enable_compute_attempt:v1:"
_STOP = "Unconfirmed Enable placement. Keep holds; reconcile operations and late arrivals. Never replay."


def _check(ok):
    if not ok:
        raise ValueError(_STOP)


def _call(method):
    @wraps(method)
    def guarded(self, scope, fence, *args):
        try:
            _check(not self._inside and not self._failed and self._owner == (
                os.getpid(), threading.get_ident()))
            self._inside = True
            if self._scope is None:
                _check(method.__name__ == "inventory")
                self._open(scope, fence)
            _check(type(scope) is place.Scope and type(fence) is str
                   and self._scope == scope and self._fence == fence)
            self._guard()
            result = method(self, *args)
            self._guard()
            self._inside = False
            return result
        except BaseException as exc:
            self._failed = True
            if not isinstance(exc, Exception):
                raise
        raise ValueError(_STOP)
    return guarded


def _wire(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


class ComputeWave:
    """One dedicated client for one staffed SupervisedHub.watch_once."""

    def __init__(self, local_client):
        # A nonblocking local snapshot, never a provider lookup or refresh.
        # A long wait before approval or drain may outlive the initial client.
        _check(callable(local_client))
        self._local_client = local_client
        self._client = None
        self._scope = self._store = None
        self._failed = self._inside = False
        self._records = []
        self._ops = []
        self._seen = []
        self._ids = [None] * 5
        self._offered = None
        self._final = 0

    def _attach(self, store, reviewer, current, marker):
        _check(self._store is None and not self._failed and type(reviewer) is witness.Reviewer
               and reviewer.live() and callable(current) and callable(marker))
        self._owner = os.getpid(), threading.get_ident()
        self._store, self._reviewer = store, reviewer
        self._current, self._marker = current, marker

    def _prepared(self, until=None):
        client = self._local_client()
        horizon = int(time.time()) + place._WAVE_SECONDS + 120 if until is None else until
        _check(type(client) is http.Compute and client.covers(horizon) is True)
        return client

    def _open(self, scope, fence):
        _check(type(scope) is place.Scope and type(fence) is str and handoff.cut._valid_ticket(fence)
               and fence != "0"*32 and scope.project == e.PROJECT and scope.anchor == e.NODE
               and scope.task == e.TASK and scope.inventory_zones == place.ZONES
               and scope.provenance_sha256 == place.PROOF and type(scope.ready_by) is int)
        r = scope.request
        config = handoff._validate(r)
        self._reviewer.confirm(r.ticket, config)
        _check(all(zone in _US for zone in r.zones))
        self._specs, _ = place._reviewed(r, fleet._specifications(config, r.zones))
        _check(lanes.digest(self._specs) == scope.plan_sha256)
        self._scope, self._fence = scope, fence
        self._client = self._prepared(scope.ready_by)
        self._start = self._last = time.time(), time.monotonic()
        _check(self._start[0] < scope.ready_by <= min(r.expires_at, int(self._start[0])+1200))
        self._key = _SEAL + r.ticket
        self._identity = lanes.digest([scope._asdict(), fence])
        self._guard(admit=True)
        self._journal(fresh=True)

    def _guard(self, admit=False):
        s = self._scope
        _check(not self._failed and self._inside and self._reviewer.live()
               and self._current(s, self._fence) is True and self._client.covers(s.ready_by) is True)
        wall, tick = time.time(), time.monotonic()
        estimated = self._start[0] + (tick - self._start[1])
        threshold = s.ready_by
        if admit:
            threshold = min(threshold, s.completion.verified_at + 120, s.request.armed_at + 900)
        _check(self._last[0] <= wall and self._last[1] <= tick and abs(wall-estimated) < 3
               and max(wall, estimated) < threshold and not self._failed)
        self._last = wall, tick
        handoff._receipt(s.request, s.completion, wall, admission=admit)
        return tick + (threshold - max(wall, estimated))

    def _route(self, db):
        s = self._scope
        self._marker(db)
        handoff._check_pair(db, s.request, "placing", s.completion)
        # The final handoff independently validates every arrival. A normal
        # upload can be in progress while devices start.
        handoff._check_route(db, s.request)
        _check(not db.execute("SELECT 1 FROM enable_lane_claims WHERE generation=?",
                              (s.request.ticket,)).fetchone())

    def _journal(self, *, fresh=False, records=None):
        # No network I/O or waiting under the Hub lock.
        def encode(rows):
            return _wire([self._identity, rows]).decode()

        writing = fresh or records is not None
        with (self._store.tx() if writing else self._store._conn()) as db:
            if not writing:
                db.execute("BEGIN")
            self._route(db)
            old = encode(self._records)
            if fresh:
                _check(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                                  (self._key, old)).rowcount == 1)
            if records is not None:
                _check(db.execute("UPDATE settings SET value=? WHERE key=? AND value=?",
                                  (encode(records), self._key, old)).rowcount == 1)
                old = encode(records)
            _check(db.execute("SELECT value FROM settings WHERE key=?",
                              (self._key,)).fetchone() == (old,))
            self._guard(admit=len(self._ops) < 5)
            if not writing:
                db.execute("ROLLBACK")
        if records is not None:
            self._records = records

    def _request(self, method, path, params, body=None):
        admit = len(self._ops) < 5

        def current():
            self._guard(admit=admit)
            if method == "POST":
                self._journal()  # Including both physical write boundaries.
            return True
        result = self._client.request(method, path, params, body, deadline=self._guard(admit=admit),
                                      current=current)
        current()
        return result

    def _get(self, path, params):
        return self._request("GET", path, params)

    def _operation(self, i):
        spec, old = self._specs[i], self._ops[i]
        path = f"/zones/{spec['zone']}/operations/{old['name']}"
        raw = self._get(path, {"fields": receipts.FIELDS})
        op = receipts.operation(raw, spec, self._records[i]["request_id"])
        self._ops[i] = wave._advance(spec, old, op)
        wave._distinct(self._ops)
        return op

    def _snapshot(self, *, complete=False):
        for _ in range(241):
            result = self._read(complete)
            if result is not None:
                return result
            # Only re-read a known insert while the two projections settle.
            # Never repeat a POST, or wait out a failed request.
            time.sleep(min(2, max(0, self._guard(admit=len(self._ops) < 5) - time.monotonic())))
        raise ValueError(_STOP)

    def _read(self, complete):
        self._journal()
        visible, pending = inventory.scan(self._get, identities=True)
        expected = {(s["zone"], s["body"]["name"]) for s in self._specs[:len(self._ops)]}
        _check((set(visible) | set(pending)) <= expected)
        if complete:
            _check(len(self._ops) == 5 and not pending)
        waiting = False
        rows = []
        for i in range(len(self._ops)):
            spec = self._specs[i]
            key = spec["zone"], spec["body"]["name"]
            op = self._operation(i)
            if key not in pending and op["status"] != "DONE":
                waiting = True
            if key in pending:
                label, number, target, kind, state = pending[key]
                _check((label, number, kind) == (op["name"], op["id"], "insert")
                       and (target is None or op.get("targetId") == target)
                       and wave._PROGRESS.index(state) <= wave._PROGRESS.index(op["status"]))
            machine = None
            if key in visible:
                zone, name = key
                raw = self._get(f"/zones/{zone}/instances/{name}", {"fields": machines.FIELDS})
                machine = machines.instance(raw, spec, visible[key]["id"])
                power, prior = wave._POWER, self._seen[i]
                _check(power.index(visible[key]["status"]) <= power.index(machine["status"])
                       and (prior is None or power.index(prior) <= power.index(machine["status"])))
                _check(self._ids[i] in (None, machine["id"]))
                self._seen[i], self._ids[i] = machine["status"], machine["id"]
                if "targetId" not in op:
                    waiting = True
                else:
                    _check(machine["id"] == op["targetId"])
                if complete and (machine["status"] != "RUNNING" or visible[key]["status"] != "RUNNING"):
                    _check(self._final == 1)
                    waiting = True
            else:
                _check(self._seen[i] is None)
                if key not in pending or op["status"] == "DONE":
                    waiting = True
            rows.append(dict(operation=dict(op), instance=machine, body_sha256=lanes.digest(spec["body"])))
        if waiting:
            return None
        result = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                      zones=list(place.ZONES), accepted=rows)
        wave._prefix(result, self._specs, self._ops, self._seen)
        return result

    @_call
    def inventory(self):
        result = wave._inventory()
        if self._final == 0:
            _check(not self._ops and not self._records and self._offered is None)
            self._snapshot()
        else:
            _check(self._final in (1, 2) and self._offered == "closed"
                   and all(op["status"] == "DONE" for op in self._ops))
            for row in self._snapshot(complete=True)["accepted"]:
                machine = dict(row["instance"])
                zone = machine.pop("zone")
                result["zones"][zone].append(dict(machine, body_sha256=row["body_sha256"]))
        self._journal()
        self._final += 1
        return result

    @_call
    def wave_snapshot(self):
        _check(self._final == 1 and self._offered is None and len(self._records) == len(self._ops))
        result = self._snapshot()
        # Let an ordinary transition settle *before* offering a prefix. Once
        # offered, any further difference requires stopping, not resubmitting.
        if 0 < len(self._ops) < 5:
            for _ in range(32):
                subsequent = self._snapshot()
                if lanes.digest(subsequent) == lanes.digest(result):
                    break
                result = subsequent
            else:
                raise ValueError(_STOP)
        self._offered = lanes.digest(result) if len(self._ops) < 5 else "closed"
        return result

    @_call
    def insert_wave(self, lane, zone, body, prefix):
        _check(self._final == 1 and type(lane) is int and lane == len(self._ops) == len(self._records) < 5
               and type(prefix) is str and prefix == self._offered and type(zone) is str)
        spec = self._specs[lane]
        _check(zone == spec["zone"] and type(body) is bytes and body == _wire(spec["body"]))
        # The independent, exclusive reservation prevents another writer.
        observed = self._read(False)
        _check(observed is not None and lanes.digest(observed) == prefix)
        self._offered = None
        rid = str(uuid.uuid4())
        _check(rid not in {r["request_id"] for r in self._records})
        attempt = dict(lane=lane, zone=zone, body_sha256=hashlib.sha256(body).hexdigest(),
                       request_id=rid, prefix=prefix)
        self._journal(records=[*self._records, attempt])
        self._journal()
        raw = self._request("POST", f"/zones/{zone}/instances",
                            {"fields": receipts.FIELDS, "requestId": rid}, body)
        op = receipts.operation(raw, spec, rid)
        wave._distinct([*self._ops, op])
        self._journal(records=[*self._records[:-1], dict(attempt, operation=dict(op))])
        self._ops.append(op)
        self._seen.append(None)
        return dict(op)

    @_call
    def observe(self, zone, name):
        _check(self._final == 1 and self._offered == "closed" and type(zone) is type(name) is str)
        i = next(i for i, op in enumerate(self._ops) if op["status"] != "DONE")
        _check((zone, name) == (self._specs[i]["zone"], self._ops[i]["name"]))
        for _ in range(241):
            self._journal()
            op = self._operation(i)
            if op["status"] == "DONE":
                return dict(op)
            time.sleep(min(5, max(0, self._guard() - time.monotonic())))
        raise ValueError(_STOP)
