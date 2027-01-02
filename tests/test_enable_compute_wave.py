"""Generated v1 replies only. No credentials, GPUs, API clients or launches."""
from copy import deepcopy
import json
import threading
from types import SimpleNamespace

import pytest

from bmb_eval import enable_placement as fleet, hub
from test_enable_compute_instance import response
from test_enable_place_once import case, Fixture, FENCE  # noqa: F401
from tools import enable_compute_wave as compute


def _page(what, rows):
    page = {"kind": f"compute#{what[:-1]}AggregatedList"}
    if not rows:
        return dict(page, warning={"code": "NO_RESULTS_ON_PAGE"})
    scopes = page["items"] = {}
    for row in rows:
        name = "zones/" + row["zone"].split("/")[-1]
        scopes.setdefault(name, {what: []})[what].append(row)
    return page


class Fake:
    def __init__(self, f):
        self.f, self.ops, self.log = f, [], []
        self.hook = lambda path, result: result
        self.hold = False

    def covers(self, until):
        return True

    def request(self, method, path, params, body, *, deadline, current):
        f = self.f
        assert current() and deadline > compute.time.monotonic()
        compute.http._target(method, path, params, body)
        self.log.append((method, path))
        if method == "POST":
            i = len(self.ops)
            # A second connection must already see this exact intent.
            trail = f.store.setting(compute._SEAL + f.scope.request.ticket)[1]
            assert len(trail) == i+1 and "operation" not in trail[-1]
            assert trail[-1]["request_id"] == params["requestId"]
            op = Fixture.insert(f, f.scope, FENCE, i, f.zones[i], body)
            result = dict(op, clientOperationId=params["requestId"], kind="compute#operation")
            self.ops.append(deepcopy(result))
        elif path == "/aggregated/operations":
            result = _page("operations", [{k: v for k, v in op.items()
                                           if k not in ("clientOperationId", "kind", "selfLink")}
                                          for op in self.ops if op["status"] != "DONE"])
        elif path == "/aggregated/instances":
            result = _page("instances", [
                dict(name=f.plan[i]["body"]["name"], id=op["targetId"], zone=op["zone"], status="RUNNING")
                for i, op in enumerate(self.ops) if "targetId" in op])
        elif "/instances/" in path:
            i = int(path[-1])
            result = response(f.plan[i], target=str(200+i))
        else:
            i = int(path[-1])
            op = self.ops[i]
            assert path.endswith("/" + op["name"])
            if len(self.ops) == 5 and not self.hold:
                op.update(status="DONE", targetId=str(200+i))
            result = deepcopy(op)
        return self.hook(path, result)


def transport(f, monkeypatch):
    client = Fake(f)
    monkeypatch.setattr(compute.http, "Compute", Fake)
    return compute.ComputeWave(lambda: client)


class Witness:
    def live(self):
        return True

    def confirm(self, ticket, config):
        assert ticket == config["generation"]


@pytest.fixture
def bound(case, tmp_path, monkeypatch):  # noqa: F811
    f = case
    f.zones = (*compute._US, *compute._US, compute._US[1])
    f.plan = fleet._specifications(f.config, f.zones)
    f.r = f.r._replace(zones=f.zones)
    f.reserve_wave = f.reserve
    f.store = hub.HubStore(tmp_path)
    f.key = compute._SEAL + f.r.ticket

    def wait(t):
        f.elapsed += t
        f.now += t

    monkeypatch.setattr(compute, "time", SimpleNamespace(
        time=f.mod.time.time, monotonic=f.mod.time.monotonic, sleep=wait))
    # The full owner -> queue path is exercised without these doubles in
    # test_enable_delivery_switch.py.
    monkeypatch.setattr(compute.witness, "Reviewer", Witness)
    monkeypatch.setattr(compute.handoff, "_check_pair", lambda *a: None)
    monkeypatch.setattr(compute.handoff, "_check_route", lambda *a, **kw: None)
    f.t = transport(f, monkeypatch)
    f.client = f.t._local_client()
    f.t._attach(f.store, Witness(), f.current, lambda db: None)
    f.run = lambda: compute.wave.WavePlacement(f, f.t)(f.r, f.c, f.plan)
    return f


def test_one_wave(bound):
    f = bound
    assert f.run() == tuple(f.config["boots"])
    assert f.calls == list(range(5))
    history = f.store.setting(f.key)[1]
    assert len(history) == 5 == len({item["request_id"] for item in history})
    assert [item["operation"]["id"] for item in history] == [str(100+i) for i in f.calls]
    assert not any(f.r.config in json.dumps(row) for row in history)
    assert f.t._final == 3
    with pytest.raises(ValueError):
        f.t.inventory(f.scope, FENCE)


def refused(f):
    with pytest.raises(ValueError, match="reconcile"):
        f.run()
    original = list(f.client.log)
    with pytest.raises(ValueError):
        f.t.inventory(f.scope, FENCE)
    assert f.client.log == original


@pytest.mark.parametrize("i", range(5))
@pytest.mark.parametrize("fault", ["lost", "foreign", "duplicate", "conflict", "revoke", "timeout",
                                   "deleted", "new-approval", "client-lost", "journal-change"])
def test_no_second_dispatch_after_failure(bound, i, fault):
    f = bound

    def after(path, raw):
        if not path.endswith("/instances") or raw.get("kind") != "compute#operation" or len(f.calls) != i+1:
            return raw
        if fault == "lost":
            raise TimeoutError("synthetic private response")
        elif fault == "foreign":
            raw["targetLink"] += "-alien"
        elif fault == "duplicate":
            raw["clientOperationId"] = "12345678-1234-4def-8abc-123456789abc"
        elif fault == "conflict":
            raw["warnings"] = [{"code": "unknown"}]
        elif fault == "revoke":
            f.revoked = True
        elif fault == "timeout":
            compute.time.sleep(120)
        elif fault == "deleted":
            f.store.q("DELETE FROM settings WHERE key=?", (f.key,))
        elif fault == "new-approval":
            f.t._reviewer.live = lambda: False
        elif fault == "client-lost":
            f.client.covers = lambda until: False
        else:
            f.store.set_setting(f.key, ["altered"])
        return raw

    f.client.hook = after
    refused(f)
    assert f.calls == list(range(i+1))
    if fault not in ("deleted", "journal-change"):
        rows = f.store.setting(f.key)[1]
        assert len(rows) == i+1 and "operation" not in rows[-1]
        assert all("operation" in row for row in rows[:-1])


@pytest.mark.parametrize("field", ["id", "name", "targetId", "operationType", "status", "extra",
                                   "recycled", "unreachable", "status-missing", "id-missing"])
def test_conflicting_aggregate_prevents_next_insert(bound, field):
    f = bound

    def poison(path, raw):
        if path == "/aggregated/operations" and len(f.calls) == 1:
            rows = next(iter(raw["items"].values()))["operations"]
            if field == "extra":
                rows.append(dict(rows[0], name="unreviewed", id="666", targetLink=rows[0]["targetLink"]+"-2"))
            elif field == "recycled":
                rows.append(dict(rows[0]))
            elif field == "unreachable":
                raw["unreachables"] = ["zones/unknown"]
            elif field.endswith("-missing"):
                del rows[0][field.split("-")[0]]
            else:
                rows[0][field] = dict(id="32", name="k", targetId="3487",
                                     operationType="delete", status="RUNNING")[field]
        return raw

    f.client.hook = poison
    refused(f)
    assert f.calls == [0]


@pytest.mark.parametrize("stage", ["PENDING", "PROVISIONING", "STAGING", "RUNNING"])
def test_natural_progress_between_reads(bound, stage):
    f = bound
    scans = []

    def progress(path, raw):
        if path == "/aggregated/operations" and len(f.calls) == 1:
            scans.append(1)
            if len(scans) == 1:
                f.client.ops[0].update(status="RUNNING", targetId="200")
        if path == "/aggregated/instances" and len(f.calls) == 1 and "items" in raw:
            next(iter(raw["items"].values()))["instances"][0]["status"] = stage
        if "/instances/" in path and len(f.calls) == 1:
            raw["status"] = stage
        return raw

    f.client.hook = progress
    assert f.run() == tuple(f.config["boots"])
    assert len(scans) >= 4
    assert f.calls == list(range(5))


@pytest.mark.parametrize("fault", ["no-boot", "wrong-label", "wrong-id", "missing", "new-machine",
                                   "changed-operation", "backwards", "permission-lost", "same-id"])
def test_hardware_and_route_must_hold_after_ready(bound, fault):
    f = bound
    original = f.ready
    checks = []

    def ready(*args):
        checks.append(1)
        accepted = original(*args)
        if fault == "permission-lost":
            f.revoked = True
        return accepted

    def alter(path, raw):
        if not checks:
            return raw
        if path.endswith("/operations/operation-0"):
            if fault == "changed-operation":
                raw["id"] = "99"
            elif fault == "backwards":
                raw["status"] = "PENDING"
        if path == "/aggregated/instances":
            rows = next(iter(raw["items"].values()))["instances"]
            if fault == "missing":
                rows.pop(0)
            elif fault == "new-machine":
                rows.append(dict(rows[0], id="7111", name="bmb-enable-other"))
            elif fault == "same-id":
                rows[0]["id"] = rows[1]["id"]
        if "/instances/" in path:
            if fault == "no-boot":
                raw["shieldedInstanceConfig"]["enableSecureBoot"] = False
            elif fault == "wrong-label":
                raw["labels"]["bmb-pilot-node"] = "other"
            elif fault == "wrong-id":
                raw["id"] = "294"
        return raw

    f.ready, f.client.hook = ready, alter
    refused(f)
    assert f.calls == list(range(5)) and checks == [1]


def test_pending_expires_once_without_serial_deadline(bound):
    f = bound
    f.client.hold = True
    refused(f)
    assert f.now == f.r.expires_at and f.calls == list(range(5))
    assert not hasattr(f, "receipts")


def test_existing_durable_record_prevents_any_request(bound):
    f = bound
    f.store.set_setting(f.key, ["prior"])
    refused(f)
    assert not f.client.log and f.store.setting(f.key) == ["prior"]


def test_lost_approval_before_placement(bound):
    f = bound
    f.t._reviewer.live = lambda: False
    refused(f)
    assert not f.client.log


def test_decline_after_expired_credentials(bound):
    f = bound
    f.client.covers = lambda until: False
    refused(f)
    assert not f.client.log


def test_no_foreign_writer_before_data_flows(bound):
    f = bound
    worker = threading.Thread(target=lambda: pytest.raises(ValueError, f.t.inventory, None, FENCE))
    worker.start()
    worker.join(timeout=2)
    assert not worker.is_alive()
    refused(f)
    assert not f.client.log


@pytest.mark.parametrize("key", ["prefix", "body", "lane", "zone", "scope", "fence"])
def test_caller_offer_is_exact_before_recheck(bound, key):
    f = bound
    original = f.t.insert_wave

    def mismatch(*args):
        args = list(args)
        args[["scope", "fence", "lane", "zone", "body", "prefix"].index(key)] = {
            "prefix": "1"*64, "body": args[4] + b" ", "lane": False, "zone": "us-east5-a",
            "scope": args[0]._replace(ready_by=args[0].ready_by-1), "fence": "9"*32}[key]
        return original(*args)

    f.t.insert_wave = mismatch
    refused(f)
    assert not f.calls


def test_change_after_offered_prefix_stops_before_next_request(bound):
    f = bound
    original = f.t.insert_wave

    def change(*args):
        if len(f.calls) == 1:
            f.client.ops[0]["status"] = "RUNNING"
        return original(*args)

    f.t.insert_wave = change
    refused(f)
    assert f.calls == [0] and len(f.store.setting(f.key)[1]) == 1


def test_legacy_presence_never_posts(bound):
    f = bound
    name = compute.inventory._LEGACY

    def existing(path, raw):
        if path == "/aggregated/instances":
            zone = "https://compute.googleapis.com/compute/v1/projects/biomodelbench/zones/us-central1-a"
            return _page("instances", [dict(name=name, zone=zone, id="42", status="TERMINATED")])
        return raw

    f.client.hook = existing
    refused(f)
    assert not f.calls and not f.store.setting(f.key)[1]


def test_client_must_be_current_even_after_a_long_wait(bound):
    f = bound
    assert f.t._prepared() is f.client
    f.client.covers = lambda until: False
    with pytest.raises(ValueError):
        f.t._prepared()
    first = f.client
    f.client = Fake(f)
    f.t._local_client = lambda: f.client
    assert f.run() == tuple(f.config["boots"])
    assert not first.log and f.calls == list(range(5))


@pytest.mark.parametrize("visible", [False, True])
def test_no_waiting_out_missing_operation_after_offer(bound, visible):
    f = bound
    original = f.t.insert_wave
    omissions = []

    def show(path, raw):
        if visible and path.endswith("/instances") and raw.get("kind") == "compute#operation":
            f.client.ops[0].update(targetId="200")
        return raw

    def omit_once(path, raw):
        if path == "/aggregated/operations" and not omissions:
            omissions.append(1)
            return _page("operations", [])
        return raw

    def change(*args):
        if len(f.calls) == 1:
            f.client.hook = omit_once
        return original(*args)

    f.client.hook = show
    f.t.insert_wave = change
    refused(f)
    assert f.calls == [0] and omissions == [1] and f.elapsed == 0


def test_journal_must_survive_to_physical_dispatch(bound):
    f = bound
    original = f.client.request

    def missing(method, path, params, body, **kwargs):
        if method == "POST":
            f.store.q("DELETE FROM settings WHERE key=?", (f.key,))
        return original(method, path, params, body, **kwargs)

    f.client.request = missing
    refused(f)
    assert f.calls == [] and not any(method == "POST" for method, path in f.client.log)
