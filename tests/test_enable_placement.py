"""An unsuccessful Enable H100 insert may leave a temporary STOPPING instance."""
import pytest

from bmb_eval import enable_shared as e, sealed_launcher as vm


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
