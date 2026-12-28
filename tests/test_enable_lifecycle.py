"""Shared Enable cleanup requires both a recorded insert target and proof of removal."""
import json
import sqlite3
from contextlib import closing, nullcontext
from types import SimpleNamespace

import pytest
from test_enable_shared import install_fixture

from bmb_eval import enable_shared as e, hub, sealed_launcher as vm


FIRST, SECOND = [zone for zone, _ in vm.PLACES[:2]]
KEY = "sealed_launch:" + e.NODE
TARGET = {"zone": FIRST, "id": "10"}
MISSING = {"error": {"code": 404}}
TERMINAL = {"id": "10", "status": "TERMINATED",
            "labels": {"bmb-role": "sealed-node", "bmb-pilot-node": e.NODE}}
INSERT = {"status": "DONE", "operationType": "insert", "targetId": "10"}
QUOTA = {**INSERT, "error": {"errors": [{"code": "QUOTA_EXCEEDED"}]}}
DELETE = {**INSERT, "operationType": "delete"}


@pytest.fixture
def cloud(monkeypatch):
    api = SimpleNamespace(instance=TERMINAL, rejected=None, delete=DELETE,
                          after_delete=MISSING, calls=[])

    def call(method, url, body=None):
        zone = url.split("/zones/")[1].split("/")[0]
        base = f"{vm.API}/projects/{e.PROJECT}/zones/{zone}/instances"
        assert url == (base if method == "POST" else f"{base}/{vm.instance_name(e.NODE)}")
        api.calls.append((method, zone))
        if method == "GET":
            if zone == FIRST and isinstance(api.instance, Exception):
                raise api.instance
            return api.instance if zone == FIRST else MISSING
        if method == "POST":
            if zone == FIRST and api.rejected is not None:
                api.instance = api.rejected
                return QUOTA
            return {**INSERT, "targetId": "20"}
        assert method == "DELETE" and zone == FIRST
        api.instance = api.after_delete
        if isinstance(api.delete, Exception):
            raise api.delete
        return api.delete

    monkeypatch.setattr(vm, "_project", lambda: e.PROJECT)
    monkeypatch.setattr(vm, "_call", call)
    return api


@pytest.fixture
def store(tmp_path, monkeypatch):
    # Exercise real queries and JSON round-trips, including CLI reopen, entirely in memory.
    with closing(sqlite3.connect(":memory:", isolation_level=None)) as db:
        monkeypatch.setattr(hub.HubStore, "_conn", lambda self: nullcontext(db))
        s = hub.HubStore(tmp_path)
        install_fixture(s)
        e.set_mode(s, "activate")
        s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) "
            "VALUES ('fixture','a',?,0,'queued','m')", (e.TASK,))
        s.set_setting(KEY, {"at": 1, "zone": FIRST, "place": 0, "pilot_project": e.PROJECT,
                            "shared_enable_v6": True, "enable_target": TARGET})
        yield s


def launch(target=None, start=0):
    return vm.launch(e.NODE, e.POINTERS, e.ACTIVE, start_at=start, enable_target=target)


def test_rejected_insert_cannot_adopt_same_label_replacement_next_cycle(cloud):
    cloud.instance = MISSING
    cloud.rejected = {**TERMINAL, "id": "11"}
    result = launch()
    assert "error" in result and result["enable_target"] == TARGET
    assert [c for c in cloud.calls if c[0] != "GET"] == [("POST", FIRST)]
    cloud.calls.clear()
    again = launch(result["enable_target"], result["place"] + 1)
    assert "error" in again and again["enable_target"] == TARGET
    assert all(method == "GET" for method, _ in cloud.calls)


def test_rechecks_identity_immediately_before_delete(monkeypatch, cloud):
    call = vm._call

    def replace(method, url, body=None):
        result = call(method, url, body)
        if method == "GET" and result == TERMINAL:
            cloud.instance = {**TERMINAL, "id": "11"}
        return result

    monkeypatch.setattr(vm, "_call", replace)
    result = launch(dict(TARGET), 1)
    assert "error" in result and result["enable_target"] == TARGET
    assert cloud.calls.count(("GET", FIRST)) >= 2
    assert all(method == "GET" for method, _ in cloud.calls)


@pytest.mark.parametrize("operation, observed", [("insert", "10"), ("insert", "11"),
                                                 ("delete", "10")])
def test_polled_operation_cannot_switch_target(monkeypatch, cloud, operation, observed):
    call = vm._call
    poll = f"{vm.API}/projects/{e.PROJECT}/zones/{FIRST}/operations/fixture"

    def pending(method, url, body=None):
        if url == poll:
            assert method == "GET"
            return QUOTA if operation == "insert" else DELETE
        result = call(method, url, body)
        if method == ("POST" if operation == "insert" else "DELETE"):
            return {"operationType": operation, "status": "PENDING", "targetId": "11",
                    "selfLink": poll}
        return result

    monkeypatch.setattr(vm, "_call", pending)
    monkeypatch.setattr(vm.time, "sleep", lambda seconds: None)
    if operation == "insert":
        cloud.instance, cloud.rejected = MISSING, {**TERMINAL, "id": observed}
        result = launch()
        assert "enable_target" not in result
        assert [c for c in cloud.calls if c[0] != "GET"] == [("POST", FIRST)]
    else:
        result = launch(dict(TARGET), 1)
        assert result["enable_target"] == TARGET
        assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST)]
    assert "error" in result


@pytest.mark.parametrize("prior", [None, {"zone": FIRST}, {**TARGET, "id": "11"},
                                   {**TARGET, "zone": SECOND}, {**TARGET, "id": 10}])
def test_prior_target_required_for_both_cleanup_paths(cloud, store, prior):
    record = store.setting(KEY)
    if prior is None:
        record.pop("enable_target")
    else:
        record["enable_target"] = prior
    store.set_setting(KEY, record)
    assert "error" in launch(prior, 1)
    assert vm.remove_stopped(store, now=999999) == 0
    assert "removed" not in store.setting(KEY)
    assert all(method == "GET" for method, _ in cloud.calls)


@pytest.mark.parametrize("instance", [
    {key: value for key, value in TERMINAL.items() if key != "id"},
    {**TERMINAL, "id": "11"},
    {**TERMINAL, "status": "STOPPING"},
    {**TERMINAL, "labels": {"bmb-pilot-node": e.NODE}},
])
def test_periodic_cleanup_refuses_unverified_instance(cloud, store, instance):
    cloud.instance = instance
    assert vm.remove_stopped(store, now=999999) == 0
    assert "removed" not in store.setting(KEY)
    assert all(method == "GET" for method, _ in cloud.calls)


@pytest.mark.parametrize("path", ["initial", "rejected", "periodic"])
@pytest.mark.parametrize("op, after", [
    pytest.param({**DELETE, "error": {"errors": [{"code": "PERMISSION_DENIED"}]}},
                 MISSING, id="denied"),
    pytest.param({**DELETE, "error": {}}, MISSING, id="ambiguous-error"),
    pytest.param({**DELETE, "httpErrorStatusCode": 403}, MISSING, id="http-error"),
    pytest.param({**DELETE, "status": "RUNNING"}, MISSING, id="timeout"),
    pytest.param({**DELETE, "status": "PENDING"}, MISSING, id="pending-timeout"),
    pytest.param(INSERT, MISSING, id="wrong-operation"),
    pytest.param({**DELETE, "targetLink": "other"}, MISSING, id="wrong-resource"),
    pytest.param({**DELETE, "targetId": "11"}, MISSING, id="wrong-id"),
    pytest.param({"status": "DONE", "operationType": "delete"}, MISSING, id="missing-id"),
    pytest.param(None, MISSING, id="null"),
    pytest.param(OSError("disconnected"), MISSING, id="transport"),
    pytest.param(DELETE, TERMINAL, id="still-present"),
    pytest.param(DELETE, {"error": {"code": 403}}, id="unknown"),
    pytest.param(DELETE, OSError("disconnected"), id="unreachable"),
    pytest.param(DELETE, {"error": {"code": 404.0}}, id="malformed-absence"),
    pytest.param(DELETE, {**MISSING, "status": "RUNNING"}, id="contradictory"),
    pytest.param(DELETE, MISSING, id="confirmed"),
])
def test_cleanup_requires_confirmed_delete_and_fresh_absence(
        monkeypatch, cloud, store, path, op, after):
    wait = vm._wait
    monkeypatch.setattr(vm, "_wait", lambda initial: wait(initial, timeout=0))
    cloud.delete, cloud.after_delete = op, after
    # Only the positive control: Python considers 404.0 == 404.
    confirmed = op is DELETE and after is MISSING
    if path == "periodic":
        assert vm.remove_stopped(store, now=999999) == int(confirmed)
        assert ("removed" in store.setting(KEY)) == confirmed
    else:
        if path == "rejected":
            cloud.instance, cloud.rejected = MISSING, TERMINAL
            result = launch()
        else:
            result = launch(dict(TARGET), 1)
        if confirmed:
            assert "error" not in result and result["zone"] == SECOND
            assert result["enable_target"] == {"zone": SECOND, "id": "20"}
        else:
            assert "error" in result and result["enable_target"] == TARGET
    writes = [("POST", FIRST)] if path == "rejected" else []
    writes.append(("DELETE", FIRST))
    if confirmed and path != "periodic":
        writes.append(("POST", SECOND))
    assert [c for c in cloud.calls if c[0] != "GET"] == writes
    if confirmed:
        deleted = cloud.calls.index(("DELETE", FIRST))
        checked = cloud.calls.index(("GET", FIRST), deleted + 1)
        if path != "periodic":
            assert checked < cloud.calls.index(("POST", SECOND))


@pytest.fixture
def tick(monkeypatch, cloud, store):
    # Run a full iteration synchronously, including reclaim, cleanup, due and launch.
    class EndCycle(Exception):
        pass

    def stop(_):
        raise EndCycle

    monkeypatch.setattr(vm, "threading", SimpleNamespace(
        Thread=lambda target, **kw: SimpleNamespace(start=target)))

    def run(now, delete_elapsed=0):
        def clock():
            return now + (delete_elapsed if ("DELETE", FIRST) in cloud.calls else 0)

        monkeypatch.setattr(vm, "time", SimpleNamespace(time=clock, sleep=stop))
        with pytest.raises(EndCycle):
            vm.loop(store)
        assert not store.setting("sealed_launch:last_error")
        return store.setting(KEY)

    return run


@pytest.mark.parametrize("after, elapsed", [(MISSING, 0), (TERMINAL, vm.RETRY_S + 1)])
def test_failed_periodic_delete_blocks_same_cycle_relaunch(cloud, store, tick, after, elapsed):
    cloud.delete = {**DELETE, "error": {"errors": [{"code": "PERMISSION_DENIED"}]}}
    cloud.after_delete = after
    now = 999999
    assert vm.due(store, now=now) == [(e.NODE, e.POINTERS)]
    failed = tick(now, delete_elapsed=elapsed)
    finished = now + elapsed
    assert failed["cleanup_retry_after"] == finished + vm.RETRY_S and "removed" not in failed
    assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST)]
    cloud.calls.clear()
    assert tick(finished + 1) == failed and not cloud.calls
    cloud.delete, cloud.after_delete = DELETE, MISSING
    launched = tick(finished + vm.RETRY_S + 1)
    expected = [("DELETE", FIRST)] if after == TERMINAL else []
    assert [c for c in cloud.calls if c[0] != "GET"] == expected + [("POST", FIRST)]
    assert launched["enable_target"] == {"zone": FIRST, "id": "20"}


def test_loop_keeps_target_through_stopping_and_waiting(cloud, tick):
    now = 999999
    cloud.instance = {**TERMINAL, "status": "RUNNING"}
    waiting = tick(now)
    assert waiting["state"] == "waiting" and waiting["enable_target"] == TARGET
    cloud.instance = {**TERMINAL, "status": "STOPPING"}
    now += vm.COOLDOWN_S + 1
    pending = tick(now)
    assert pending["cleanup_retry_after"] > now and pending["enable_target"] == TARGET
    assert all(method == "GET" for method, _ in cloud.calls)
    cloud.instance = TERMINAL
    launched = tick(now + vm.RETRY_S + 1)
    assert launched["enable_target"] == {"zone": launched["zone"], "id": "20"}
    assert [c for c in cloud.calls if c[0] != "GET"] == [
        ("DELETE", FIRST), ("POST", launched["zone"])]


def test_manual_launch_round_trips_target_through_hub_state(cloud, store, capsys):
    argv = ["--state", str(store.state), "confidential-launch", e.NODE]
    cloud.instance = {**TERMINAL, "id": "11"}
    with pytest.raises(SystemExit, match="did not launch"):
        hub.main(argv)
    assert "error" in json.loads(capsys.readouterr().out)
    assert store.setting(KEY)["enable_target"] == TARGET
    assert all(method == "GET" for method, _ in cloud.calls)
    cloud.instance = TERMINAL
    hub.main(argv)
    result = json.loads(capsys.readouterr().out)
    assert result["enable_target"] == {"zone": FIRST, "id": "20"}
    assert store.setting(KEY)["enable_target"] == result["enable_target"]
    assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST), ("POST", FIRST)]


@pytest.mark.parametrize("prior", [{"state": "launching"}, {"cleanup_retry_after": 10**12}])
def test_manual_launch_respects_ongoing_cleanup(cloud, store, prior):
    record = {**store.setting(KEY), **prior}
    store.set_setting(KEY, record)
    with pytest.raises(SystemExit, match="pending"):
        hub.main(["--state", str(store.state), "confidential-launch", e.NODE])
    assert not cloud.calls and store.setting(KEY) == record


def test_manual_launch_rotates_after_rejection(cloud, store):
    store.set_setting(KEY, {**store.setting(KEY), "error": "capacity", "place": 0})
    cloud.instance = MISSING
    hub.main(["--state", str(store.state), "confidential-launch", e.NODE])
    assert [c for c in cloud.calls if c[0] != "GET"] == [("POST", SECOND)]
    assert store.setting(KEY)["enable_target"] == {"zone": SECOND, "id": "20"}


@pytest.mark.parametrize("changed", [
    {"targetId": "11"}, {"name": "wrong"}, {"selfLink": "wrong"},
    {"operationType": "insert"}, {"zone": []}, {"targetLink": "wrong"},
])
def test_every_polled_operation_must_agree(monkeypatch, cloud, changed):
    original = vm._call
    url = f"{vm.API}/projects/{e.PROJECT}/zones/{FIRST}"
    expected = {**DELETE, "selfLink": url + "/operations/run-1", "name": "run-1",
                "zone": url, "targetLink": url + "/instances/" + vm.instance_name(e.NODE)}
    steps = iter([{**expected, "status": "RUNNING", **changed}, expected])

    def call(method, path, body=None):
        if path == expected["selfLink"]:
            return next(steps)
        result = original(method, path, body)
        return {**expected, "status": "PENDING"} if method == "DELETE" else result

    monkeypatch.setattr(vm, "_call", call)
    monkeypatch.setattr(vm.time, "sleep", lambda seconds: None)
    result = launch(dict(TARGET), 1)
    assert "error" in result and result["enable_target"] == TARGET
    assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST)]


def test_missing_shared_settings_cannot_fall_back_to_generic_dispatch(cloud):
    conf = {k: v for k, v in e.ACTIVE.items() if k != "pilot_task"}
    assert "error" in vm.launch(e.NODE, e.POINTERS, conf)
    assert not cloud.calls


@pytest.mark.parametrize("conflict", [{"targetLink": "unrelated"}, {"name": "wrong"}])
def test_intermediate_only_conflict_blocks_fallback(monkeypatch, cloud, conflict):
    base = f"{vm.API}/projects/{e.PROJECT}/zones/{FIRST}"
    poll = base + "/operations/delete-1"
    original = vm._call
    stages = iter([{**DELETE, "status": "RUNNING", **conflict}, DELETE])

    def call(method, path, body=None):
        if path == poll:
            return next(stages)
        result = original(method, path, body)
        return {**DELETE, "status": "PENDING", "selfLink": poll} if method == "DELETE" else result

    monkeypatch.setattr(vm, "_call", call)
    monkeypatch.setattr(vm.time, "sleep", lambda seconds: None)
    assert "error" in launch(dict(TARGET), 1)
    assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST)]


def test_waiting_preserves_retry_position(cloud):
    cloud.instance = {**TERMINAL, "status": "RUNNING"}
    assert launch(dict(TARGET), 2)["place"] == 2
    assert all(method == "GET" for method, _ in cloud.calls)


def test_rejected_insert_cleanup_without_a_new_launch(cloud, store):
    previous = store.setting(KEY)
    previous.pop("zone")
    store.set_setting(KEY, {**previous, "error": "capacity"})
    assert vm.remove_stopped(store, now=999999) == 1
    assert store.setting(KEY)["removed"] == 999999
    assert [c for c in cloud.calls if c[0] != "GET"] == [("DELETE", FIRST)]
