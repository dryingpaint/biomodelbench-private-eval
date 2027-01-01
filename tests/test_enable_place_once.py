"""Synthetic placement only. Never contact a cloud or run a worker."""
import ast
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from bmb_eval import enable_lanes as lanes, enable_placement, enable_pool_config as pool
from bmb_eval import enable_shared as e, scorer_drain as cut, sealed_launcher as vm
from bmb_eval.hub import HubStore
from test_enable_handoff import fake_polls
from test_scorer_drain import setup_enable

NOW = 1798755360  # expired synthetic evidence
FENCE = "f" * 32


class Fixture:
    def approved_zones(self, r, c):
        return self.zones

    def reserve(self, scope):
        if hasattr(self, "scope"):
            return None
        self.scope = scope
        return FENCE

    def current(self, scope, fence):
        return self.scope == scope and fence == FENCE and not self.revoked

    def inventory(self, scope, fence):
        assert self.current(scope, fence)
        return self.snapshot

    def insert(self, scope, fence, lane, zone, raw):
        assert self.current(scope, fence)
        body = json.loads(raw)
        assert self.plan[lane] == dict(body=body, project=e.PROJECT, lane=lane, zone=zone)
        assert lane == len(self.calls)
        self.calls.append(lane)
        zone_url = f"{vm.API}/projects/{e.PROJECT}/zones/{zone}"
        operation = f"operation-{lane}"
        self.op = dict(id=str(100 + lane), name=operation, status="PENDING",
                       selfLink=f"{zone_url}/operations/{operation}", zone=zone_url,
                       targetLink=f"{zone_url}/instances/{body['name']}", operationType="insert")
        self.snapshot["zones"][zone].append(dict(name=body["name"], id=str(200 + lane),
                                                status="RUNNING", body_sha256=lanes.digest(body)))
        return dict(self.op)

    def observe(self, scope, fence, zone, operation):
        assert self.current(scope, fence)
        assert operation == self.op["name"] and self.op["zone"].endswith("/" + zone)
        return dict(self.op, status="DONE", targetId=str(199 + len(self.calls)))

    def ready(self, scope, fence, receipts):
        assert self.current(scope, fence)
        self.receipts = receipts
        return receipts == tuple((boot, str(200 + i), str(100 + i))
                                 for i, boot in enumerate(self.config["boots"]))

    def run(self):
        return self.mod.Placement(self, self)(self.r, self.c, self.plan)


@pytest.fixture
def case(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_handoff as h, enable_place_once as mod

    def forbidden(*args, **kwargs):
        pytest.fail("no live access")

    for name in ("_project", "_token", "_call", "launch", "_wait", "_enable_wait", "_enable_delete"):
        monkeypatch.setattr(vm, name, forbidden)
    for name in ("BMB_STREAM_IDLE_EXIT_S", "BMB_ENABLE_IDLE_EXIT_S"):
        monkeypatch.delenv(name, raising=False)
    s = HubStore(tmp_path)
    setup_enable(s, monkeypatch)
    f = Fixture()
    f.calls, f.revoked, f.mod, f.h = [], False, mod, h
    f.now, f.elapsed = NOW, 0
    monkeypatch.setattr(mod, "time", SimpleNamespace(time=lambda: f.now,
                                                     monotonic=lambda: f.elapsed))
    f.snapshot = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                      zones={z: [] for z in mod.ZONES}, pending=[])
    ticket = "a" * 32
    f.config = dict(generation=ticket, slots=5, boots=[f"{i+1:032x}" for i in range(5)],
                    digest=mod.IMAGE, source=mod.SOURCE, seed_generation="23", seed_sha256="d"*64)
    s.set_setting(pool.SETTING, f.config)
    s.set_setting(cut.GENERATION + e.NODE, ticket)
    f.zones = ("us-central1-a", "us-central1-a", "us-east5-a", "europe-west4-c", "us-east5-a")
    f.plan = enable_placement.plan(s, zones=f.zones)
    f.r = h.Request(ticket, pool.canonical(f.config), "b"*64, "c"*64,
                    lanes.digest(f.config), NOW - 1, NOW + 300, f.zones)
    f.c = h.Completion("24", NOW, lanes.digest(dict(
        schema="enable-owner-swap/v1", generation=ticket, hub_fingerprint=f.r.fingerprint,
        manifest_sha256=f.r.manifest_sha256, review_sha256=f.r.review_sha256,
        image_digest=mod.IMAGE, object_generation="24", verified_at=NOW,
    )))
    return f


def refused(f):
    with pytest.raises(ValueError, match="reconcile"):
        f.run()


def test_real_reviewed_plan_once(case):
    f = case
    assert f.run() == tuple(f.config["boots"])
    assert f.scope == f.mod.Scope(f.r, f.c, e.PROJECT, e.NODE, e.TASK, f.mod.ZONES,
                                  lanes.digest(f.plan), f.mod.PROOF, f.r.expires_at)
    assert len(f.receipts) == 5
    refused(f)
    assert f.calls == list(range(5))


def test_match_owner_source_image_and_provenance_without_loading_owner_cli(case):
    path = Path(__file__).resolve().parents[1] / "deploy/confidential/enable/swap.py"
    pins = {stmt.targets[0].id: stmt.value.value
            for stmt in ast.parse(path.read_text()).body if isinstance(stmt, ast.Assign)
            and isinstance(stmt.targets[0], ast.Name) and isinstance(stmt.value, ast.Constant)}
    assert (pins["SOURCE"], pins["DIGEST"], pins["PROOF"]) == (
        case.mod.SOURCE, case.mod.IMAGE, case.mod.PROOF,
    )


def test_independent_callbacks_race_at_one_durable_authority_boundary(case):
    # Synthetic atomic compare-and-set only. No persistence claim for this fake.
    start = threading.Barrier(2)
    lock = threading.Lock()
    old = case.reserve

    def reserve(scope):
        start.wait(timeout=3)
        with lock:
            return old(scope)

    def run():
        try:
            return case.run()
        except ValueError:
            return None

    case.reserve = reserve
    with ThreadPoolExecutor(max_workers=2) as threads:
        attempts = [threads.submit(run) for _ in range(2)]
    assert {a.result() for a in attempts} == {None, tuple(case.config["boots"])}
    assert case.calls == list(range(5))


@pytest.mark.parametrize("change", [
    lambda f: f.plan.reverse(),
    lambda f: f.plan[0].update(lane=False),
    lambda f: f.plan[4].update(project="other"),
    lambda f: f.plan[3].update(zone="us-east5-a"),
    lambda f: setattr(f, "zones", f.zones[::-1]),
    lambda f: setattr(f, "r", f.r._replace(zones=f.zones[::-1])),
    lambda f: setattr(f, "r", f.r._replace(zones=f.zones + ("other",))),
    lambda f: f.plan[4]["body"].pop("shieldedInstanceConfig"),
    lambda f: f.plan[4]["body"].update(confidentialInstanceConfig={}),
    lambda f: f.plan[4]["body"]["scheduling"].update(provisioningModel="SPOT"),
    lambda f: f.plan[2]["body"]["metadata"]["items"].pop(),
    lambda f: f.plan[3]["body"]["networkInterfaces"][0].update(accessConfigs=[{}]),
    lambda f: f.plan[0]["body"]["serviceAccounts"][0].update(email="other"),
    lambda f: setattr(f, "c", f.c._replace(object_generation="25")),
    lambda f: setattr(f, "r", f.r._replace(review_sha256="f"*64)),
    lambda f: setattr(f, "now", NOW + 121),
    lambda f: setattr(f, "now", NOW - 1),
])
def test_check_whole_plan_before_reservation(case, change):
    change(case)
    refused(case)
    assert not hasattr(case, "scope") and not case.calls


@pytest.mark.parametrize("bad", [
    dict(source="9"*40), dict(digest="sha256:"+"8"*64), dict(seed_sha256="0"*64),
    dict(boots=["a"*32, "1"*32, "2"*32, "3"*32, "4"*32]),
    dict(boots=["0"*32, "1"*32, "2"*32, "3"*32, "4"*32]),
])
def test_even_canonical_manifest_cannot_change_signed_release(case, bad):
    cfg = {**case.config, **bad}
    r = case.r._replace(config=pool.canonical(cfg), manifest_sha256=lanes.digest(cfg))
    with pytest.raises(ValueError):
        case.mod._reviewed(r, case.plan)


@pytest.mark.parametrize("change", [
    lambda s: s.update(project="other"),
    lambda s: s.update(anchor="foreign"),
    lambda s: s.update(complete=1),
    lambda s: s.update(pending=["insert"]),
    lambda s: s.update(nextPageToken="next"),
    lambda s: s["zones"].pop("us-east5-a"),
    lambda s: s["zones"]["europe-west4-c"].append(dict(name=vm.instance_name(e.NODE),
                                                       status="STOPPED")),
])
def test_any_inventory_ambiguity_stops_before_dispatch(case, change):
    change(case.snapshot)
    refused(case)
    assert not case.calls


@pytest.mark.parametrize("change", [
    dict(id="500"), dict(name="operation-other"), dict(targetId=False), dict(targetId="01"),
    dict(targetId="0"), dict(status="PENDING"), dict(operationType="delete"), dict(error={}),
    dict(httpErrorStatusCode=500), dict(zone="other"), dict(selfLink="https://other"),
    dict(targetLink="wrong/instance"),
])
def test_uncertain_operation_never_retried(case, change):
    old = case.observe
    case.observe = lambda *args: {**old(*args), **change}
    refused(case)
    refused(case)
    assert case.calls == [0]


@pytest.mark.parametrize("what", ["drop", "revoked", "utc", "monotonic", "clock-backwards",
                                  "body", "identity", "drift", "interrupt"])
def test_partial_stays_held_even_on_restart(case, what):
    old = case.insert

    def effect(*args):
        result = old(*args)
        if len(case.calls) == 3:
            if what == "drop":
                raise ConnectionError("never echo this sensitive diagnostic")
            if what == "interrupt":
                raise KeyboardInterrupt
            if what == "revoked":
                case.revoked = True
            if what == "utc":
                case.now += 300
            if what == "monotonic":
                case.elapsed += 300
            if what == "clock-backwards":
                case.now -= 1
            if what == "drift":
                case.plan[3]["body"].clear()
            if what in ("body", "identity"):
                row = case.snapshot["zones"]["us-central1-a"][0]
                row["id" if what == "identity" else "body_sha256"] = "replaced"
        return result

    case.insert = effect
    with pytest.raises(KeyboardInterrupt if what == "interrupt" else ValueError) as exc:
        case.run()
    assert "sensitive" not in str(exc.value)
    refused(case)
    assert case.calls == [0, 1, 2] and not hasattr(case, "receipts")


@pytest.mark.parametrize("gate,expected", [
    ("approved_zones", 0), ("reserve", 0), ("current", 0), ("ready", 5),
])
@pytest.mark.parametrize("value", [None, 1, "yes", "0"*32])
def test_missing_or_ambiguous_authority(case, gate, expected, value):
    setattr(case, gate, lambda *args: value)
    refused(case)
    assert len(case.calls) == expected


def test_late_revocation_and_missing_client(case):
    f = case
    with pytest.raises(ValueError):
        f.mod.Placement(None, f)(f.r, f.c, f.plan)
    assert not f.calls

    def late(*args):
        f.revoked = True
        return True

    f.ready = late
    refused(f)
    assert len(f.calls) == 5


@pytest.mark.parametrize("drift", ["name", "operation", "instance", "initial", "after-ready"])
def test_bound_receipts_and_final_inventory(case, drift):
    insert, ready = case.insert, case.ready

    def respond(*args):
        op = insert(*args)
        if len(case.calls) == 2:
            if drift == "name":
                op.update(name="operation-0", selfLink=op["zone"] + "/operations/operation-0")
            if drift == "operation":
                op["id"] = "100"
            if drift == "initial":
                return dict(op, targetId="999")
        return dict(op, status="DONE", targetId="200" if drift == "instance"
                    else str(199 + len(case.calls)))

    def ready_then_changed(*args):
        ok = ready(*args)
        case.snapshot["pending"].append("unexpected")
        return ok

    case.insert, case.ready = respond, ready_then_changed
    refused(case)
    assert len(case.calls) == (5 if drift == "after-ready" else 2)


@pytest.mark.parametrize("field", ["now", "elapsed"])
def test_approval_must_still_be_fresh_at_first_insert(case, field):
    current = case.inventory

    def delayed(*args):
        setattr(case, field, getattr(case, field) + 121)
        return current(*args)

    case.inventory = delayed
    refused(case)
    assert not case.calls


def test_reservation_was_consumed_before_interruption(case):
    old = case.reserve

    def interrupted(scope):
        old(scope)
        raise KeyboardInterrupt

    case.reserve = interrupted
    with pytest.raises(KeyboardInterrupt):
        case.run()
    case.reserve = old
    refused(case)
    assert not case.calls


@pytest.mark.parametrize("seconds,per_lane,completed", [
    (1199, False, 5), (1200, False, 5), (1201, False, 5),
    (239, True, 5), (240, True, 5), (400, True, 3), (610, True, 2),
])
def test_one_service_horizon_for_all_lanes(case, seconds, per_lane, completed):
    case.r = case.r._replace(expires_at=NOW + 3500)
    insert, ready = case.insert, case.ready

    def delayed(fn, *args):
        result = fn(*args)
        case.now += seconds
        case.elapsed += seconds
        return result

    if per_lane:
        case.insert = lambda *args: delayed(insert, *args)
    else:
        case.ready = lambda *args: delayed(ready, *args)
    if seconds * (5 if per_lane else 1) < 1200:
        assert case.run() == tuple(case.config["boots"])
    else:
        refused(case)
        refused(case)
    assert len(case.calls) == completed
    assert case.scope.ready_by == NOW + 1200


@pytest.mark.parametrize("outcome", [
    "ready", "lost", "partial", "revoked", "stale", "late", "entry-skew", "inventory-skew",
    "lane-skew", "monotonic-back", "exact-three", "warm", "below-three",
])
def test_hub_release_to_placement_barrier(case, tmp_path, monkeypatch, outcome):
    """Real local drain, release, barrier and readback; no worker or provider I/O."""
    f, h = case, case.h
    monkeypatch.setattr(h, "time", f.mod.time)
    s = HubStore(tmp_path / "cut")
    setup_enable(s, monkeypatch)
    ticket = cut.prepare_enable_pool(s)
    f.config["generation"] = ticket
    fp = cut.enable_pool_fingerprint(s, ticket, f.config)
    r = h.arm(s, ticket, f.config, fingerprint=fp, review_sha256="c"*64,
              manifest_sha256=lanes.digest(f.config), expires_at=NOW + 1800, zones=f.zones)
    c = h.Completion("24", NOW, lanes.digest(dict(
        schema="enable-owner-swap/v1", generation=ticket, hub_fingerprint=fp,
        manifest_sha256=r.manifest_sha256, review_sha256=r.review_sha256,
        image_digest=f.mod.IMAGE, object_generation="24", verified_at=NOW,
    )))
    insert, ready, inventory = f.insert, f.ready, f.inventory

    def held():
        return bool(s.q("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?",
                        (h._BARRIER,)))

    def dispatch(scope, fence, *args):
        assert held() and s.setting(pool.SETTING) == f.config
        f.plan = enable_placement.plan(s, zones=f.zones)
        op = insert(scope, fence, *args)
        if len(f.calls) == 1:
            if outcome == "monotonic-back":
                f.elapsed -= 0.5
            if outcome in ("lane-skew", "warm", "below-three"):
                f.now += 240
            if outcome in ("warm", "below-three"):
                f.elapsed += 240 if outcome == "warm" else 237.1
        if len(f.calls) == 2 and outcome == "lost":
            raise ConnectionError("lost reply after insert")
        return op

    def confirm(*args):
        assert held()
        f.elapsed = 1800 if outcome == "late" else 1000
        f.now = NOW + f.elapsed
        for i in range(4 if outcome == "partial" else 5):
            s.q("INSERT INTO enable_lane_hello VALUES (?,?,?,1)",
                (i, r.manifest_sha256, NOW if outcome == "stale" else f.now))
        ok = ready(*args)
        f.revoked = outcome == "revoked"
        return ok

    def snapshot(*args):
        if not f.calls and outcome in ("inventory-skew", "exact-three"):
            f.elapsed += 90 if outcome == "inventory-skew" else 3
        return inventory(*args)

    f.insert, f.ready, f.inventory = dispatch, confirm, snapshot
    adapter = f.mod.Placement(f, f)

    def place(*args):
        if outcome == "entry-skew":
            f.elapsed += 20  # between Hub guard and callback; do not rebase here
        return adapter(*args)

    kw = dict(zones=f.zones, poll_completion=lambda req: c,
              initial_polls=lambda r, c: fake_polls(h, s, r, c),
              still_authorized=lambda *args: True, verify_current=lambda *args: True,
              place_once=place)
    if outcome in ("ready", "warm", "below-three"):
        assert h.run(s, r, **kw) == c and not held()
    else:
        with pytest.raises(ValueError):
            h.run(s, r, **kw)
        assert held() and not s.q("SELECT 1 FROM enable_lane_claims")
    with pytest.raises(ValueError):
        h.run(s, r, **kw)
    counts = {"lost": 2, "entry-skew": 0, "inventory-skew": 0, "lane-skew": 1,
              "monotonic-back": 1, "exact-three": 0}
    assert len(f.calls) == counts.get(outcome, 5)
