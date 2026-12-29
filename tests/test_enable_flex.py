"""Exercise real instance construction, probe and poll validation with no cloud access."""
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from bmb_eval import enable_flex as flex, enable_shared as e, sealed_launcher as vm

ZONES = list(dict.fromkeys(z for z, _ in vm.PLACES))
ZONE = ZONES[1]
BASE = f"{vm.API}/projects/{e.PROJECT}/zones"
NAME = vm.instance_name(e.NODE)
ENDPOINT = f"{BASE}/{ZONE}/instances"
PROBES = [call("GET", f"{BASE}/{z}/instances/{NAME}") for z in ZONES]
MISSING = {"error": {"code": 404}}
INSERT = {"status": "DONE", "operationType": "insert", "targetId": "91"}
POLL = f"{BASE}/{ZONE}/operations/fixture-1"
PENDING = {**INSERT, "status": "PENDING", "selfLink": POLL}


@pytest.fixture
def cloud(monkeypatch):
    monkeypatch.setattr(vm, "_project", Mock(return_value=e.PROJECT))
    monkeypatch.setattr(vm, "_call", Mock())
    monkeypatch.setattr(vm.time, "sleep", lambda _: None)
    return vm._call


@pytest.mark.parametrize("network", [None, "restricted"])
def test_preserve_sealed_body_and_only_request_one_bounded_flex_vm(cloud, network):
    cloud.side_effect = [MISSING] * len(ZONES) + [PENDING, INSERT]
    authorize = Mock(side_effect=lambda: cloud.call_args_list == PROBES)
    result = flex.start_once(network, ZONE, authorize)
    authorize.assert_called_once_with()
    assert result == {"name": NAME, "model": "FLEX_START", "zone": ZONE,
                      "place": vm.PLACES.index((ZONE, "FLEX_START")),
                      "enable_target": {"zone": ZONE, "id": "91"}}
    expected = vm.instance_body(NAME, ZONE, "FLEX_START", e.PROJECT, e.ACTIVE,
                                {**e.POINTERS, "BMB_NODE_ID": e.NODE}, network)
    expected["scheduling"]["maxRunDuration"] = {"seconds": "10800"}
    assert expected["scheduling"]["instanceTerminationAction"] == "DELETE"
    assert cloud.call_args_list == PROBES + [call("POST", ENDPOINT, expected), call("GET", POLL)]


@pytest.mark.parametrize("zone, network", [("other", None), ("spot-only", None),
                                          (ZONE, ""), (ZONE, "../network"), (ZONE, False)])
def test_invalid_input_before_metadata(cloud, monkeypatch, zone, network):
    monkeypatch.setattr(vm, "PLACES", vm.PLACES + [("spot-only", "SPOT")])
    with pytest.raises(ValueError):
        flex.start_once(network, zone, lambda: True)
    vm._project.assert_not_called()
    cloud.assert_not_called()


@pytest.mark.parametrize("project", ["another", OSError("sensitive")])
def test_project_must_match(cloud, project):
    vm._project.side_effect = [project]
    with pytest.raises(ValueError, match="^Flex-start preflight failed; no insert attempted[.]$"):
        flex.start_once(None, ZONE, lambda: True)
    cloud.assert_not_called()


def test_no_authorizer_rejected_before_metadata(cloud):
    with pytest.raises(ValueError, match="authorization"):
        flex.start_once(None, ZONE, None)
    vm._project.assert_not_called()
    cloud.assert_not_called()


@pytest.mark.parametrize("last", [
    None, OSError("sensitive"), {"error": {"code": 403}}, {"error": {"code": 404.0}},
    {**MISSING, "status": "RUNNING"},
    *[{"id": "91", "status": state, "labels": {"bmb-role": "sealed-node", "bmb-pilot-node": e.NODE}}
      for state in ("RUNNING", "STOPPING", "TERMINATED")],
])
def test_even_last_zone_requires_confirmed_absence(cloud, last):
    cloud.side_effect = [MISSING] * (len(ZONES) - 1) + [last]
    authorize = Mock(return_value=True)
    with pytest.raises(ValueError, match="preflight"):
        flex.start_once(None, ZONE, authorize)
    authorize.assert_not_called()
    assert cloud.call_args_list == PROBES


@pytest.mark.parametrize("answer", [False, None, 1, "yes", ValueError("sensitive")])
def test_requires_explicit_authorization_after_preflight(cloud, answer):
    cloud.side_effect = [MISSING] * len(ZONES)
    authorize = Mock(side_effect=[answer])
    with pytest.raises(ValueError, match="^Flex-start preflight failed; no insert attempted[.]$"):
        flex.start_once(None, ZONE, authorize)
    authorize.assert_called_once_with()
    assert cloud.call_args_list == PROBES


@pytest.mark.parametrize("responses", [
    [None], [OSError("sensitive")], [{**INSERT, "targetId": None}],
    [{"status": "DONE", "operationType": "insert"}], [{**INSERT, "operationType": "delete"}],
    [{**INSERT, "error": {"errors": [{"code": "QUOTA_EXCEEDED"}]}}],
    [{**INSERT, "error": {}}], [{**INSERT, "httpErrorStatusCode": 403}],
    [{**INSERT, "httpErrorMessage": "sensitive"}], [{**INSERT, "targetLink": "other"}],
    [PENDING, OSError("sensitive")], [PENDING, {**INSERT, "targetId": "92"}],
    [PENDING, {**INSERT, "status": "RUNNING", "name": "other"}],
])
def test_unverified_insert_never_cleans_up_or_retries(cloud, responses):
    cloud.side_effect = [MISSING] * len(ZONES) + responses
    with pytest.raises(ValueError, match="^Flex-start insert unconfirmed; do not retry[.]$"):
        flex.start_once(None, ZONE, lambda: True)
    assert [c.args[:2] for c in cloud.call_args_list[len(ZONES):]] == (
        [("POST", ENDPOINT)] + [("GET", POLL)] * (len(responses) - 1))


@pytest.mark.parametrize("outcome", ["ordinary", "late", "conflict", "timeout"])
def test_only_one_shot_waits_for_full_capacity_window(monkeypatch, cloud, outcome):
    elapsed = 0

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds

    def reply(method, url, body=None):
        if url == POLL:
            if elapsed <= 1200 or outcome == "timeout":
                return PENDING
            return INSERT if outcome == "late" else {**INSERT, "targetId": "92"}
        return PENDING if method == "POST" else MISSING

    monkeypatch.setattr(vm, "time", SimpleNamespace(time=lambda: elapsed, sleep=advance))
    cloud.side_effect = reply
    if outcome == "ordinary":
        assert vm._enable_wait(PENDING, ZONE) is None and elapsed == 300
        assert cloud.call_args_list == [call("GET", POLL)] * 60
        return

    if outcome == "late":
        assert flex.start_once(None, ZONE, lambda: True)["enable_target"]["id"] == "91"
    else:
        with pytest.raises(ValueError, match="do not retry"):
            flex.start_once(None, ZONE, lambda: True)
    assert elapsed == (1320 if outcome == "timeout" else 1205)
    assert [c.args[:2] for c in cloud.call_args_list[len(ZONES):]] == (
        [("POST", ENDPOINT)] + [("GET", POLL)] * (elapsed // 5))
