"""Enable legacy cleanup and offline, generation-bound v7 placement."""
import json
import re
from email.message import Message

import pytest

from bmb_eval import enable_lanes, hub
from bmb_eval import enable_once, enable_placement as placement, enable_pool_config as pool
from bmb_eval import enable_shared as e, sealed_launcher as vm
from bmb_eval import scorer_drain as cut
from bmb_eval.hub import HubStore
from test_enable_lifecycle import tick as _tick, cloud as _cloud, store as _store
from test_enable_once_lease import case as _once_fixture
from test_scorer_drain import setup_enable

once_fixture = _once_fixture
tick, cloud, store = _tick, _cloud, _store

MISSING = {"error": {"code": 404}}
QUOTA = {"status": "DONE", "operationType": "insert", "targetId": "937",
         "error": {"errors": [{"code": "QUOTA_EXCEEDED"}]}}
STOPPING = {"id": "937", "status": "STOPPING",
            "labels": {"bmb-role": "sealed-node", "bmb-pilot-node": e.NODE}}


def place(monkeypatch, *observations, failed=QUOTA, dedicated=False):
    """First zone rejects immediately; the second zone returns the observations."""
    posts, deletes, sleeps = [], [], []
    states = iter(observations)
    first, second, _ = [p[0] for p in vm.PLACES[:3]]

    def cloud(method, url, body=None):
        zone = url.split("/zones/")[1].split("/")[0]
        if method == "POST":
            posts.append(zone)
            return {first: QUOTA, second: failed}.get(
                zone, {"status": "DONE", "operationType": "insert", "targetId": "939"})
        if method == "DELETE":
            deletes.append(zone)
            return {"status": "DONE", "operationType": "delete", "targetId": "937"}
        assert method == "GET"
        state = next(states, observations[-1]) if zone == second and second in posts and not deletes else MISSING
        if isinstance(state, Exception):
            raise state
        return state

    monkeypatch.setattr(vm, "_project", lambda: e.PROJECT)
    monkeypatch.setattr(vm, "_call", cloud)
    monkeypatch.setattr(vm.time, "sleep", sleeps.append)
    conf = dict(e.RELEASE, pilot_project="dedicated") if dedicated else e.ACTIVE
    return vm.launch(e.NODE, e.POINTERS, conf), posts, deletes, sleeps


@pytest.mark.parametrize("last", [MISSING, {**STOPPING, "status": "TERMINATED"}])
def test_quota_cleanup_tries_third_zone(monkeypatch, last):
    result, posts, deletes, sleeps = place(monkeypatch, last)
    assert posts == [z for z, _ in vm.PLACES[:3]]
    assert result["place"] == 2 and "error" not in result
    assert deletes == ([] if last == MISSING else [vm.PLACES[1][0]])
    assert not sleeps


def test_untruncated_quota_code_controls_retry(monkeypatch):
    long_error = {"errors": [{"message": "x" * 400, "code": "QUOTA_EXCEEDED"}]}
    failed = {**QUOTA, "error": long_error}
    result, posts, deletes, _ = place(monkeypatch, MISSING, failed=failed)
    assert result.get("place") == 2 and len(posts) == 3 and not deletes


@pytest.mark.parametrize("last", [
    STOPPING,
    {**STOPPING, "status": "RUNNING"},
    {**STOPPING, "status": "SUSPENDED"},
    {**STOPPING, "status": "TERMINATED", "id": "938"},
    {**STOPPING, "status": "TERMINATED", "labels": {"bmb-pilot-node": "other"}},
    {**STOPPING, "status": "TERMINATED", "labels": {"bmb-pilot-node": e.NODE}},
    {"error": {"code": 403}},
    {"error": {"code": 404.0}},
    {"error": {"code": 404}, "status": "RUNNING"},
    OSError("API connection interrupted"),
    {"error": None},
    None,
])
def test_uncertain_cleanup_stops_and_records_original_quota_and_place(monkeypatch, last):
    result, posts, deletes, sleeps = place(monkeypatch, last)
    assert len(posts) == 2 and not deletes
    assert not sleeps
    assert result["place"] == 1 and "QUOTA_EXCEEDED" in str(result["error"])


@pytest.mark.parametrize("instance", [
    {**STOPPING, "id": "938"}, {**STOPPING, "labels": {"bmb-pilot-node": "other"}},
    {**STOPPING, "labels": {}}, {**STOPPING, "status": "PROVISIONING"},
])
def test_wrong_initial_instance_is_not_polled_or_deleted(monkeypatch, instance):
    result, posts, deletes, sleeps = place(monkeypatch, instance)
    assert len(posts) == 2 and not deletes and not sleeps
    assert "error" in result


def test_same_label_different_terminal_id_is_not_the_failed_insert(monkeypatch):
    result, posts, deletes, sleeps = place(
        monkeypatch, {**STOPPING, "id": "938", "status": "TERMINATED"})
    assert result.get("place") == 1 and "error" in result
    assert len(posts) == 2 and not deletes and not sleeps


@pytest.mark.parametrize("kwargs", [
    {"failed": {**QUOTA, "error": {"errors": [{"code": "PERMISSION_DENIED"}]}}},
    {"dedicated": True},
])
def test_not_applied_to_other_errors_or_dedicated_pilots(monkeypatch, kwargs):
    result, posts, deletes, sleeps = place(monkeypatch, STOPPING, **kwargs)
    assert len(posts) == 2 and not deletes and not sleeps
    assert "error" in result


@pytest.mark.parametrize("last", [MISSING, {**STOPPING, "status": "TERMINATED"}])
def test_no_insert_target_never_deletes(monkeypatch, last):
    op = {k: v for k, v in QUOTA.items() if k != "targetId"}
    result, posts, deletes, sleeps = place(monkeypatch, last, failed=op)
    assert not deletes and not sleeps
    if last == MISSING:
        assert len(posts) == 3 and "error" not in result
    else:
        assert len(posts) == 2 and "error" in result


@pytest.mark.parametrize("extra", [{"code": "PERMISSION_DENIED"}, None, {}])
def test_no_retry_on_inconsistent_operation(monkeypatch, extra):
    mixed = {**QUOTA, "error": {"errors": [{"code": "QUOTA_EXCEEDED"}, extra]}}
    result, posts, deletes, sleeps = place(monkeypatch, MISSING, failed=mixed)
    assert len(posts) == 2 and not sleeps and not deletes
    assert result["place"] == 1 and "error" in result


def test_rotation_across_actual_launcher_cycles(monkeypatch):
    result, _, deletes, sleeps = place(monkeypatch, STOPPING)
    assert result["place"] == 1 and not deletes and not sleeps
    history = []
    state = STOPPING

    def cloud(method, url, body=None):
        zone = url.split("/zones/")[1].split("/")[0]
        history.append((method, zone))
        if method == "GET":
            return state if zone == vm.PLACES[1][0] else MISSING
        assert method == "POST" and zone == vm.PLACES[2][0]
        return {"status": "DONE", "operationType": "insert", "targetId": "939"}

    monkeypatch.setattr(vm, "_call", cloud)
    pending = vm.launch(e.NODE, e.POINTERS, e.ACTIVE, start_at=result["place"] + 1)
    assert pending["place"] == 1 and "error" in pending
    assert all(method == "GET" for method, zone in history)
    state = MISSING
    next_try = vm.launch(e.NODE, e.POINTERS, e.ACTIVE, start_at=pending["place"] + 1)
    assert next_try["zone"] == vm.PLACES[2][0]
    assert sum(method == "POST" for method, zone in history) == 1
    assert history[-1] == ("POST", next_try["zone"])


def test_existing_live_vm_is_never_replaced(monkeypatch):
    def cloud(method, url, body=None):
        assert method == "GET"
        return {**STOPPING, "status": "RUNNING"}
    monkeypatch.setattr(vm, "_project", lambda: e.PROJECT)
    monkeypatch.setattr(vm, "_call", cloud)
    assert vm.launch(e.NODE, e.POINTERS, e.ACTIVE)["state"] == "waiting"


@pytest.mark.parametrize("failed", [
    {**QUOTA, "error": {}},
    {**QUOTA, "error": {"errors": {"code": "QUOTA_EXCEEDED"}}},
    {**QUOTA, "error": {"errors": [{"code": "PERMISSION_DENIED", "message": "Quota"}]}},
    {**QUOTA, "operationType": "delete"},
    {**QUOTA, "status": "RUNNING"},
])
def test_incomplete_or_unrelated_error_does_not_retry(monkeypatch, failed):
    result, posts, deletes, sleeps = place(monkeypatch, MISSING, failed=failed)
    assert len(posts) == 2 and not deletes and not sleeps
    assert "error" in result and result["place"] == 1


def test_stockout_still_falls_back(monkeypatch):
    op = {**QUOTA, "error": {"errors": [{"code": "ZONE_RESOURCE_POOL_EXHAUSTED"}]}}
    result, posts, deletes, sleeps = place(monkeypatch, MISSING, failed=op)
    assert result.get("place") == 2 and len(posts) == 3 and not deletes and not sleeps


def _config(slots=5):
    return {
        "generation": "a" * 32,
        "slots": slots,
        "boots": [f"{i + 1:032x}" for i in range(slots)],
        "digest": "sha256:" + "b" * 64,
        "seed_generation": "196231",
        "seed_sha256": "c" * 64,
        "source": "d" * 40,
    }


@pytest.fixture
def pool_store(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("offline placement must never contact cloud services or start a VM")

    for name in ("_call", "_token", "_project", "launch"):
        monkeypatch.setattr(vm, name, forbidden)
    store = HubStore(tmp_path)
    setup_enable(store, monkeypatch)
    config = _config()
    store.set_setting(pool.SETTING, config)
    store.set_setting(cut.GENERATION + e.NODE, config["generation"])
    return store


@pytest.mark.parametrize("bad", [
    None, False, [], {}, {"extra": True}, {"slots": False}, {"slots": 5.0},
    {"slots": 2}, {"slots": "5"}, {"slots": True, "boots": ["a" * 32]},
    {"generation": "0" * 31}, {"generation": "a" * 32 + "\n"},
    {"generation": "A" * 32}, {"generation": 1},
    {"boots": tuple(_config()["boots"])}, {"boots": ["c" * 32] * 5},
    {"boots": []}, {"boots": [None, *(_config()["boots"])[1:]]},
    {"boots": [["a"], *(_config()["boots"])[1:]]},
    {"boots": ["B" * 32, *(_config()["boots"])[1:]]},
    {"boots": ["1" * 33, *(_config()["boots"])[1:]]},
    {"digest": e.DIGEST}, {"digest": "b" * 64}, {"digest": "sha256:" + "B" * 64},
    {"digest": "sha256:" + "0" * 63}, {"digest": "latest"},
    {"seed_generation": "0"}, {"seed_generation": "01"}, {"seed_generation": 3},
    {"seed_generation": "1.0"}, {"seed_generation": "３"}, {"seed_generation": "+2"},
    {"seed_generation": " 3"}, {"seed_generation": "3\n"}, {"seed_generation": ""},
    {"seed_generation": str(2**63)}, {"seed_generation": "1" * 5000},
    {"seed_sha256": "a" * 63}, {"seed_sha256": "E" * 64}, {"seed_sha256": None},
    {"source": "v7"}, {"source": "d" * 41}, {"source": "E" * 40},
    {"source": e.RELEASE["source"].rsplit("@", 1)[1]},
])
def test_pool_config_refuses_ambiguous_or_incomplete_settings(bad):
    value = {**_config(), **bad} if isinstance(bad, dict) and bad else bad
    with pytest.raises(ValueError):
        pool.validate(value)


@pytest.mark.parametrize("missing", list(_config()))
def test_pool_config_requires_every_pin(missing):
    config = _config()
    del config[missing]
    with pytest.raises(ValueError):
        pool.canonical(config)


@pytest.mark.parametrize("n", [1, 2**53 + 3, 2**63 - 1])
def test_pool_generation_is_lossless(n):
    config = dict(_config(), seed_generation=str(n))
    assert json.loads(pool.canonical(config))["seed_generation"] == str(n)


@pytest.mark.parametrize("slots", [1, 5])
def test_reviewed_pool_descriptions_are_distinct_and_read_only(pool_store, slots):
    s, config = pool_store, _config(slots)
    assert pool.validate(config) is config
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"))
    assert pool.canonical(config) == canonical
    s.set_setting(pool.SETTING, config)
    s.set_setting(enable_once.LAUNCH, {"at": 10, "removed": 11})
    s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) "
        "VALUES ('keep','a',?,2,'queued','m')", (e.TASK,))
    before = s.q("SELECT * FROM settings ORDER BY key")
    plans = placement.plan(s)
    assert [p["lane"] for p in plans] == list(range(slots))
    assert len({p["body"]["name"] for p in plans}) == slots
    assert plans == placement.plan(s)
    for p in plans:
        lane, zone, body = p["lane"], p["zone"], p["body"]
        assert p["project"] == e.PROJECT and (zone, "FLEX_START") in vm.PLACES
        assert re.fullmatch(r"[a-z][-a-z0-9]{0,61}[a-z0-9]", body["name"])
        assert body["name"] != vm.instance_name(e.NODE)
        assert body["machineType"] == f"zones/{zone}/machineTypes/a3-highgpu-1g"
        assert body["confidentialInstanceConfig"] == {"confidentialInstanceType": "TDX"}
        assert body["shieldedInstanceConfig"] == {"enableSecureBoot": True}
        assert body["serviceAccounts"] == [{"email": e.RELEASE["workload_sa"],
                                            "scopes": ["https://www.googleapis.com/auth/cloud-platform"]}]
        assert body["networkInterfaces"] == [vm.network_interface(e.PROJECT, zone, "bmb-sealed")]
        assert "accessConfigs" not in body["networkInterfaces"][0]
        assert body["disks"][0]["autoDelete"] is True
        assert body["disks"][0]["initializeParams"]["sourceImage"].endswith("/confidential-space")
        assert body["scheduling"]["provisioningModel"] == "FLEX_START"
        assert body["scheduling"]["automaticRestart"] is False
        assert body["scheduling"]["instanceTerminationAction"] == "DELETE"
        items = body["metadata"]["items"]
        metadata = {item["key"]: item["value"] for item in items}
        assert len(metadata) == len(items)
        assert metadata["tee-image-reference"] == e.RELEASE["image"].replace(e.DIGEST, config["digest"])
        assert metadata["tee-restart-policy"] == "Never"
        assert "tee-signed-image-repos" not in metadata
        assert metadata["tee-env-BMB_ENABLE_POOL"] == canonical
        assert metadata["tee-env-BMB_ENABLE_LANE"] == str(lane)
        assert metadata["tee-env-BMB_SCORER_GENERATION"] == config["generation"]
        assert metadata["tee-env-BMB_NODE_ID"] == e.NODE
        for k, v in e.POINTERS.items():
            if k != "digest":
                assert metadata["tee-env-" + k] == v
    assert s.q("SELECT * FROM settings ORDER BY key") == before
    assert s.q("SELECT id,status,node_id FROM submissions") == [("keep", "queued", None)]
    assert s.q("SELECT confidential FROM nodes") == [(json.dumps(e.POINTERS),)]
    assert s.setting(e.SETTING) == e.ACTIVE
    assert s.setting(e.HISTORY) == e.INTAKE


def test_pinned_lane_order_and_zones(pool_store):
    zone = vm.PLACES[1][0]
    assert [p["zone"] for p in placement.plan(pool_store, zones=[zone] * 5)] == [zone] * 5
    for bad in ([], zone, [zone], ["other"] * 5, [None] * 5, [zone] * 6, [(zone, "SPOT")] * 5):
        with pytest.raises(ValueError):
            placement.plan(pool_store, zones=bad)


def test_zone_inputs_cannot_change_after_validation(pool_store, monkeypatch):
    before = [vm.PLACES[0][0]] * 5
    zones = list(before)
    original = vm.instance_body

    def body(*args, **kwargs):
        zones[:] = ["other"] * 6
        return original(*args, **kwargs)

    monkeypatch.setattr(vm, "instance_body", body)
    assert [p["zone"] for p in placement.plan(pool_store, zones=zones)] == before


@pytest.mark.parametrize("slots", [1, 5])
def test_placement_metadata_round_trips_through_worker_and_hub(pool_store, slots):
    from bmb_eval import enable_pool as worker

    expected = _config(slots)
    pool_store.set_setting(pool.SETTING, expected)
    for record in placement.plan(pool_store):
        env = {
            item["key"].removeprefix("tee-env-"): item["value"]
            for item in record["body"]["metadata"]["items"] if item["key"].startswith("tee-env-")
        }
        config, lane = worker._from_env(env)
        assert (config, lane) == (expected, record["lane"])
        headers = Message()
        headers[cut.HEADER] = env["BMB_SCORER_GENERATION"]
        headers[enable_lanes.LANE] = env["BMB_ENABLE_LANE"]
        headers[enable_lanes.BOOT] = config["boots"][lane]
        headers[enable_lanes.CONFIG] = enable_lanes.digest(config)
        with pool_store.tx() as db:
            route = enable_lanes.identify(db, headers, poll=False)
            assert route.config_sha256 == enable_lanes.digest(expected)
            assert route.lane == lane and route.boot == expected["boots"][lane]
        for key in ("BMB_ENABLE_POOL", "BMB_ENABLE_LANE", "BMB_SCORER_GENERATION",
                    "BMB_NODE_ID", "KEY", "BUCKET", "POOL"):
            with pytest.raises(ValueError):
                worker._from_env({**env, key: "bad"})


@pytest.mark.parametrize("key,value", [
    (pool.SETTING, None), (pool.SETTING, {}), (pool.SETTING, dict(_config(), digest=e.DIGEST)),
    (pool.SETTING, dict(_config(), source=e.RELEASE["source"].rsplit("@", 1)[1])),
    (cut.GENERATION + e.NODE, None), (cut.GENERATION + e.NODE, "f" * 32),
    (cut.NODE + e.NODE, None), (cut.TASK + e.TASK, "ticket"),
    (cut.CUT + _config()["generation"], {}), (cut.UPLOAD, None), (cut.NOTIFIED, {}),
    ("sealed_network", None), ("sealed_network", "default"),
    ("confidential", None), ("confidential", {}), ("confidential", True),
    (e.HISTORY, dict(e.INTAKE, gpu_preview=1)), (e.HISTORY, None),
    (e.SETTING, e.INTAKE), (e.SETTING, dict(e.ACTIVE, workload_sa="wrong")),
    ("sealed_isolation:" + e.NODE, None), (enable_once.LEASE, None), (enable_once.LEASE, {}),
    (enable_once.LAUNCH, {"at": 1}), (enable_once.LAUNCH, {"at": 1, "removed": True}),
    (enable_once.LAUNCH, {"at": 10, "removed": 9}),
    (enable_once.LAUNCH, {"at": 1, "removed": 2, "error": "ambiguous"}),
    (enable_once.LAUNCH, {"at": 1, "removed": 2, "state": "waiting"}),
    (enable_once.LAUNCH, {"at": 1, "removed": 2, "cleanup_retry_after": 3}),
])
def test_pool_configuration_drift_blocks_the_entire_plan(pool_store, key, value):
    pool_store.set_setting(key, value)
    with pytest.raises(ValueError):
        placement.plan(pool_store)


@pytest.mark.parametrize("sql", [
    "UPDATE enrollments SET version=6", "UPDATE enrollments SET extra=1",
    "UPDATE enrollments SET files='{}'", "UPDATE enrollments SET used_by='other'",
    "INSERT INTO enrollments(code,task,files,created) SELECT 'dup',task,files,0 FROM enrollments",
    "INSERT INTO node_tasks SELECT task,'other',contract FROM node_tasks",
    "INSERT INTO node_tasks SELECT 'other',node_id,contract FROM node_tasks",
    "UPDATE node_tasks SET contract='{}'", "UPDATE nodes SET confidential='{}'",
    "UPDATE nodes SET accepting=0", "UPDATE nodes SET blocked='{\"tasks\":{\"t\":\"hold\"}}'",
    "UPDATE nodes SET status='{\"refused\":{\"at\":1}}'",
    "DELETE FROM settings WHERE key='enable_pool:v1'",
    "UPDATE settings SET value='{' WHERE key='enable_pool:v1'",
])
def test_pool_binding_drift_blocks_the_entire_plan(pool_store, sql):
    pool_store.q(sql)
    with pytest.raises(ValueError):
        placement.plan(pool_store)


@pytest.mark.parametrize("status", ["queued", "assigned", "once_starting", "once_claimed"])
def test_pool_waits_for_unresolved_jobs(pool_store, status):
    pool_store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,node_id,assigned) "
                 "VALUES ('s','a',?,2,?,'m',?,3)", (e.TASK, status, e.NODE))
    with pytest.raises(ValueError):
        placement.plan(pool_store)
    assert pool_store.q("SELECT status FROM submissions") == [(status,)]


@pytest.mark.parametrize("status,agent", [
    ("uploading", "a"), ("uploading_final", "a"),
    ("queued", enable_once.PREFIX + "a"), ("done", "a"),
])
def test_pool_rechecks_legacy_obligations_after_release(pool_store, status, agent):
    pool_store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) "
                 "VALUES ('s',?,?,2,?,'m')", (agent, e.TASK, status))
    with pytest.raises(ValueError):
        placement.plan(pool_store)
    assert pool_store.q("SELECT status FROM submissions") == [(status,)]


def test_pool_respects_the_existing_placement_fence(pool_store):
    with cut.placement_lock(pool_store, e.NODE), pytest.raises(ValueError):
        placement.plan(pool_store)


def test_ambiguous_pool_json_is_never_a_release(pool_store):
    duplicate = '{"slots":1,' + pool.canonical(_config())[1:]
    pool_store.q("UPDATE settings SET value=? WHERE key=?", (duplicate, pool.SETTING))
    with pytest.raises(ValueError):
        placement.plan(pool_store)


@pytest.mark.parametrize("target,field,conflict", [
    ("confidential", "image", "other"),
    (e.SETTING, "pilot_project", "not-approved"),
    (e.HISTORY, "gpu_preview", False),
    ("sealed_isolation:" + e.NODE, "namespace", "other"),
    (enable_once.LAUNCH, "removed", 0),
    ("nodes.confidential", "KEY", "foreign"),
    ("nodes.status", "refused", {"at": 1}),
    ("nodes.blocked", "why", "paused"),
    ("node_tasks.contract", "version", 6),
    ("enrollments.files", "score.py", "other"),
])
def test_predecessor_and_approval_json_must_be_unambiguous(pool_store, target, field, conflict):
    s = pool_store
    s.set_setting(enable_once.LAUNCH, {"at": 1, "removed": 2})
    s.q("UPDATE nodes SET status=?, blocked=?",
        (json.dumps({"refused": None}), json.dumps({"why": None})))
    assert len(placement.plan(s)) == 5
    if "." in target:
        table, column = target.split(".")
        where, args = "", ()
    else:
        table, column, where, args = "settings", "value", " WHERE key=?", (target,)
    raw, = s.q(f"SELECT {column} FROM {table}{where}", args, one=True)
    assert field in json.loads(raw)
    duplicate = json.dumps({field: conflict})[:-1] + "," + raw[1:]
    assert json.loads(duplicate) == json.loads(raw)  # A last-value-wins parser would miss it.
    s.q(f"UPDATE {table} SET {column}=?{where}", (duplicate, *args))
    with pytest.raises(ValueError):
        placement.plan(s)


def test_no_replacement_of_an_unsettled_poll(pool_store):
    pool_store.q("INSERT INTO enable_lane_claims "
                 "(sid,generation,lane,boot,poll,config_sha256,job_sha256,handed) "
                 "VALUES ('s',?,0,?,?,?,?,1)",
                 ("f" * 32, "b" * 32, "c" * 32, "d" * 64, "e" * 64))
    with pytest.raises(ValueError):
        placement.plan(pool_store)


def test_no_replacement_after_hello_even_if_idle(pool_store):
    pool_store.q("INSERT INTO enable_lane_hello VALUES (0,?,0,0)",
                 (enable_lanes.digest(_config()),))
    with pytest.raises(ValueError):
        placement.plan(pool_store)


def test_pool_is_released_as_five_then_as_one_with_fresh_identities(pool_store):
    s = pool_store
    s.q("DELETE FROM settings WHERE key IN (?,?)", (cut.GENERATION + e.NODE, pool.SETTING))
    names = set()
    for slots in (5, 1):
        ticket = cut.prepare_enable_pool(s)
        with pytest.raises(ValueError):
            placement.plan(s)
        config = dict(_config(slots), generation=ticket)
        if slots == 1:
            config["boots"] = ["f" * 32]
        fingerprint = cut.enable_pool_fingerprint(s, ticket, config)

        def verify(release, observed, candidate):
            return (release, observed, candidate) == (ticket, fingerprint, config)

        cut.release_enable_pool(s, ticket, config, verify_retirement_and_readiness=verify)
        plans = placement.plan(s)
        assert len(plans) == slots and plans[0]["lane"] == 0
        for record in plans:
            name = record["body"]["name"]
            assert name not in names
            names.add(name)
            items = {entry["key"]: entry["value"] for entry in record["body"]["metadata"]["items"]}
            assert items["tee-env-BMB_ENABLE_POOL"] == pool.canonical(config)
            assert items["tee-env-BMB_SCORER_GENERATION"] == ticket
        s.q("INSERT OR REPLACE INTO enable_lane_hello VALUES (0,?,0,1)",
            (enable_lanes.digest(config),))
        with pytest.raises(ValueError):
            placement.plan(s)
    assert len(names) == 6


def test_pool_stops_the_actual_manual_launch_route(pool_store):
    with pytest.raises(ValueError, match="Legacy Enable"):
        hub.main(["--state", str(pool_store.state), "confidential-launch", e.NODE])
    assert pool_store.setting(enable_once.LAUNCH) is None


def test_pool_stops_the_legacy_background_cycle(store, cloud, tick, monkeypatch):
    store.set_setting(pool.SETTING, None)
    old = store.setting(enable_once.LAUNCH)
    monkeypatch.setattr(enable_once, "retire", lambda *_: pytest.fail("legacy retire called"))
    assert tick(10000) == old
    assert cloud.calls == []


def test_pool_refuses_a_second_legacy_binding_or_isolation_record(pool_store):
    s = pool_store
    s.set_setting("sealed_isolation:alias", e.ISOLATION)
    s.q("INSERT INTO node_tasks VALUES (?, 'clone', NULL)", (e.TASK,))
    for other in ("alias", "clone"):
        with pytest.raises(ValueError, match="Legacy Enable"):
            vm.approved_image(s, {}, other)
    assert vm.approved_image(s, {}, "real-peer") == {"image": "existing-default"}


@pytest.mark.parametrize("marker", [_config(), None])
def test_pool_stops_an_otherwise_eligible_legacy_one_shot(once_fixture, marker):
    s = once_fixture.store
    assert cut.generation(s, e.NODE) is None
    s.set_setting(pool.SETTING, marker)
    with pytest.raises(ValueError, match="Legacy Enable"):
        enable_once.start(s, *once_fixture.args)
    once_fixture.launch.assert_not_called()
    assert s.setting(enable_once.LEASE) is None
    assert s.q("SELECT status FROM submissions") == [("uploading",)]


@pytest.mark.parametrize("marker", [
    _config(), _config(1), {}, None, False, "damaged", "orphan-claim", "orphan-hello",
])
def test_pool_never_falls_back_or_reclaims_even_on_partial_state(pool_store, marker):
    s = pool_store
    s.set_setting(pool.SETTING, marker)
    if marker == "damaged":
        s.q("UPDATE settings SET value='{' WHERE key=?", (pool.SETTING,))
    if marker in ("orphan-claim", "orphan-hello"):
        s.q("DELETE FROM settings WHERE key=?", (pool.SETTING,))
        if marker == "orphan-hello":
            s.q("INSERT INTO enable_lane_hello VALUES (0,?,0,0)", (enable_lanes.digest(_config()),))
        else:
            s.q("INSERT INTO enable_lane_claims "
                "(sid,generation,lane,boot,poll,config_sha256,job_sha256,handed) "
                "VALUES ('s',?,0,?,?,?,?,1)",
                ("f" * 32, "b" * 32, "c" * 32, "d" * 64, "e" * 64))
    # No valid generation to assist the ordinary handoff fence.
    s.q("DELETE FROM settings WHERE key=?", (cut.GENERATION + e.NODE,))
    s.set_setting(enable_once.LAUNCH, {
        "at": 1, "zone": vm.PLACES[0][0], "shared_enable_v6": True, "pilot_project": e.PROJECT,
    })
    s.q("INSERT INTO nodes(id,name,created,secret_sha256,confidential) "
        "VALUES ('other','other',0,'unused','{}')")
    s.q("INSERT INTO node_tasks VALUES ('other','other',NULL)")
    for task, node in ((e.TASK, e.NODE), ("other", "other")):
        s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,node_id,assigned) "
            "VALUES (?, 'a', ?, 1, 'assigned', 'm', ?, 1)", (task, task, node))
    s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) "
        "VALUES ('q','a',?,2,'queued','m')", (e.TASK,))
    assert pool.active(s)
    assert vm.reclaim(s, now=10000) == 1
    assert s.q("SELECT status,node_id FROM submissions WHERE id=?", (e.TASK,)) == [("assigned", e.NODE)]
    assert vm.due(s, now=10000) == [("other", {})]
    with pytest.raises(ValueError, match="Legacy Enable"):
        vm.approved_image(s, e.POINTERS, e.NODE)
    assert vm.default_image(s, e.POINTERS) is None
    with pytest.raises(ValueError, match="Legacy Enable"):
        vm.approved_image(s, e.POINTERS, "clone")
    assert vm.approved_image(s, {}, "other") == {"image": "existing-default"}
    before = s.setting(enable_once.LAUNCH)
    vm._launch_due(s, e.NODE, e.POINTERS)
    assert vm.remove_stopped(s, now=10000) == 0
    assert s.setting(enable_once.LAUNCH) == before
