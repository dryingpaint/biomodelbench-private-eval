"""Synthetic, in-memory Compute responses. No project lookup or transport."""

from copy import deepcopy
from itertools import product
from pathlib import Path

import pytest

from bmb_eval import enable_lanes as lanes, enable_placement, enable_pool_config

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_compute_receipt as receipt
    from tools import enable_handoff, enable_place_once as place, enable_place_wave as wave


REQUEST = "d73b1822-94ce-4cec-97ed-27729200743a"
API = "https://compute.googleapis.com/compute/v1"
WWW = "https://www.googleapis.com/compute/v1"
LINKS = ("zone", "selfLink", "targetLink")


@pytest.fixture
def specs(monkeypatch):
    monkeypatch.setattr(enable_placement.vm, "_enable_idle_exit_s", lambda: 2700)
    config = dict(generation="a"*32, slots=5, boots=[f"{i+1:032x}" for i in range(5)],
                  digest=place.IMAGE, source=place.SOURCE, seed_generation="23", seed_sha256="d"*64)
    zones = ("us-central1-a", "us-east5-a", "europe-west4-c", "us-central1-a", "us-east5-a")
    request = enable_handoff.Request(config["generation"], enable_pool_config.canonical(config),
                                     "b"*64, "c"*64, lanes.digest(config), 100, 500, zones)
    return place._reviewed(request, enable_placement._specifications(config, zones))[0]


def response(spec, status="PENDING"):
    zone = f"{API}/projects/biomodelbench/zones/{spec['zone']}"
    op = "operation-1798755360000-test"
    result = dict(kind="compute#operation", clientOperationId=REQUEST, id="18446744073709551615",
                  name=op, operationType="insert", status=status, zone=zone,
                  targetLink=zone + "/instances/" + spec["body"]["name"],
                  selfLink=zone + "/operations/" + op)
    if status == "DONE":
        result["targetId"] = "100"
    return result


def test_projection_covers_identity_and_failure_signals(specs):
    fields = receipt.FIELDS.split(",")
    assert len(set(fields)) == len(fields)
    assert set(fields) >= response(specs[0], "DONE").keys() | {
        "error", "httpErrorMessage", "httpErrorStatusCode", "warnings", "region", "operationGroupId",
    }
    assert "user" not in fields


@pytest.mark.parametrize("status", ("PENDING", "RUNNING", "DONE"))
def test_projection_cannot_mask_an_error_or_contradictory_operation(specs, status):
    spec = specs[0]
    raw = response(spec, status)
    signals = dict(error={}, httpErrorMessage="suppressed", httpErrorStatusCode=503,
                   warnings=[{"code": "PARTIAL_SUCCESS"}], region="different", operationGroupId="batch",
                   instancesBulkInsertOperationMetadata={}, setCommonInstanceMetadataOperationMetadata={},
                   getVersionOperationMetadata={}, getHealthOperationMetadata={})
    if status != "DONE":
        signals["endTime"] = "2026-12-23T18:24:01Z"
    for field, value in signals.items():
        full = raw | {field: value}
        refused({k: full[k] for k in receipt.FIELDS.split(",") if k in full}, spec)


@pytest.mark.parametrize("hosts", tuple(product((API, WWW), repeat=3)))
def test_insert_and_readback_reduce_to_the_same_canonical_operation(specs, hosts):
    for spec in specs:
        prior = None
        for status in ("PENDING", "RUNNING", "DONE"):
            raw = response(spec, status)
            if status == "RUNNING":
                raw["targetId"] = "100"
            expected = {k: v for k, v in raw.items() if k not in ("kind", "clientOperationId")}
            for key, host in zip(LINKS, hosts, strict=True):
                raw[key] = host + raw[key].removeprefix(API)
            raw.update(progress=100, user="fake@example.invalid", warnings=[], description="",
                       insertTime="2026-12-23T10:23:46.401-08:00", statusMessage="Synthetic")
            if status == "DONE":
                raw.update(startTime="2026-12-23T18:24:00Z", endTime="2026-12-23T18:24:01Z")
            before = deepcopy((raw, spec))
            normalized = receipt.operation(raw, spec, REQUEST)
            assert (raw, spec) == before
            projected = {k: raw[k] for k in receipt.FIELDS.split(",") if k in raw}
            assert receipt.operation(projected, spec, REQUEST) == normalized
            assert place._operation(normalized, spec) == expected
            if prior is not None:
                assert wave._advance(spec, prior, normalized) == expected
            prior = normalized


def refused(raw, spec, request_id=REQUEST):
    with pytest.raises(ValueError) as exc:
        receipt.operation(raw, spec, request_id)
    assert str(exc.value) == place._STOP and exc.value.__context__ is None


def test_all_required_keys_must_survive_projection(specs):
    spec = specs[0]
    for status in ("PENDING", "RUNNING", "DONE"):
        raw = response(spec, status)
        assert receipt.operation(raw, spec, REQUEST)["status"] == status
        for key in raw:
            refused({k: v for k, v in raw.items() if k != key}, spec)
            refused(raw | {key: None}, spec)


@pytest.mark.parametrize("request_id", [
    None, 1, "", REQUEST.upper(), REQUEST.replace("-", ""), REQUEST+"\n",
    "00000000-0000-0000-0000-000000000000", REQUEST.replace("-4cec-", "-1cec-"),
    REQUEST.replace("-97ed-", "-f7ed-"),
])
def test_matching_but_not_journal_uuid4(specs, request_id):
    raw = response(specs[0]) | {"clientOperationId": request_id}
    refused(raw, specs[0], request_id)


@pytest.mark.parametrize("delta", [
    dict(kind="compute#instance"), dict(clientOperationId=REQUEST[:-1]+"b"),
    dict(operationType="delete"), dict(status="SUCCESS"), dict(status="done"),
    dict(id="0"), dict(id=1), dict(id="02"), dict(id=str(2**64)),
    dict(targetId="0"), dict(targetId=True), dict(targetId="-1"), dict(targetId=str(2**64)),
    dict(error={}), dict(error=None), dict(error={"errors": [{"message": "private"}]}),
    dict(httpErrorMessage="private"), dict(httpErrorStatusCode=0), dict(httpErrorStatusCode=403),
    dict(region="us-west1"), dict(operationGroupId="group"), dict(warnings=None),
    dict(warnings=[{"code": "PARTIAL_SUCCESS"}]), dict(instancesBulkInsertOperationMetadata={}),
    dict(unrecognized="private"), dict(progress=True), dict(progress=101), dict(progress=-1),
    dict(user={}), dict(statusMessage=[]), dict(insertTime=1), dict(endTime="2026-12-03T00:00:00Z"),
])
def test_invalid_or_ambiguous_operation(specs, delta):
    refused(response(specs[0]) | delta, specs[0])


def test_exact_links_and_trusted_target(specs):
    spec = specs[0]
    raw = response(spec)
    for key in LINKS:
        link = raw[key]
        for bad in (link + "/", link + "?page=2", link + "#", link.removeprefix(API),
                    link.replace("https:", "http:"), link.replace("v1/", "beta/"),
                    link.replace("googleapis.com", "googleapis.com.invalid"),
                    link.replace("biomodelbench", "other"), link.replace("central1-a", "east5-a")):
            refused(raw | {key: bad}, spec)
    for name in ("", "../other", "x"*129, "abc/xyz"):
        refused(raw | dict(name=name, selfLink=raw["zone"]+"/operations/"+name), spec)
    for other in specs[1:]:
        refused(raw, other)
    for bad in (None, [], b"{}", {}, {"items": [raw]}):
        refused(bad, spec)
        refused(raw, bad)
    for delta in (dict(lane=False), dict(lane=1), dict(project="other"), dict(zone="other"),
                  dict(body={}), dict(body={"name": "bmb-enable-v7-"+"0"*32+"-0"})):
        other = spec | delta
        refused(response(other) if other["body"] else raw, other)


def test_done_requires_success_and_immutable_identity(specs):
    spec = specs[2]
    pending = receipt.operation(response(spec) | {"targetId": "100"}, spec, REQUEST)
    done = response(spec, "DONE")
    refused(done | {"error": {"errors": [{"code": "FAILED"}]}}, spec)
    for changed in (dict(id="200"), dict(targetId="300")):
        later = receipt.operation(done | changed, spec, REQUEST)
        with pytest.raises(ValueError, match="reconcile"):
            wave._advance(spec, pending, later)
