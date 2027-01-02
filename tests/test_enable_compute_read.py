"""Only fictitious dictionaries, never credentials, transport or cloud clients."""
from pathlib import Path

import pytest

from bmb_eval import enable_shared as e, sealed_launcher as vm

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_compute_read as inventory


API = "https://compute.googleapis.com/compute/v1/projects/biomodelbench/"
ALIAS = "https://www.googleapis.com/compute/v1/projects/biomodelbench/"
Z, OUT = "us-central1-a", "asia-south1-b"
NAME = "bmb-enable-v7-" + "a"*32 + "-2"
LEGACY = vm.instance_name(e.NODE)
PILOT = {"bmb-pilot-node": e.NODE}
EMPTY = {"code": "NO_RESULTS_ON_PAGE"}
INST, OPS = "compute#instanceAggregatedList", "compute#operationAggregatedList"


def machine(name=NAME, ident="1", z=Z, **kw):
    return dict(id=ident, name=name, zone=API+"zones/"+z, status="RUNNING") | kw


def operation(name=NAME, ident="2", z=Z, **kw):
    zone = ALIAS+"zones/"+z
    return dict(id=ident, name="operation-"+ident, status="PENDING", operationType="insert",
                zone=zone, targetLink=zone+"/instances/"+name) | kw


def page(kind, *rows, zone=Z, **kw):
    field = "instances" if kind == INST else "operations"
    scope = {field: list(rows)} if rows else {"warning": EMPTY}
    return dict(kind=kind, items={"zones/"+zone: scope}) | kw


def scan(*pages):
    replies = iter(pages)
    result = inventory.scan(lambda path, params: next(replies))
    assert list(replies) == []
    return result


def refuse(*pages):
    with pytest.raises(ValueError, match="inventory incomplete"):
        scan(*pages)


def test_scope_projection_and_pagination_both_views():
    first = page(INST, machine(LEGACY, status="TERMINATED"), machine("plain", "2"),
                 machine("other", "3", labels={"bmb-pilot-node": "different"}),
                 nextPageToken="p+=A")
    first["items"]["regions/us-west1"] = {"warning": EMPTY}
    first["items"]["global"] = {"warning": EMPTY}
    rest = page(INST, machine(NAME, "4", OUT, status="PENDING"),
                machine("other", "5", OUT, labels=PILOT), zone=OUT)
    ops = page(OPS, operation(LEGACY, "8", operationType="delete", targetId="1"),
               operation("plain", "9"), operation("bmb-enable-new", "10"),
               operation("done", "11", status="DONE"), nextPageToken="p+=A")
    last = page(OPS, operation("other", "12", OUT, status="RUNNING", targetId="5"),
                operation(NAME, "13", OUT, targetId="4"), zone=OUT, unreachables=[])
    calls = []
    replies = iter([first, rest, ops, last])

    def get(path, params):
        calls.append((path, params))
        return next(replies)

    got, pending = inventory.scan(get)
    assert got == {(Z, LEGACY): dict(id="1", status="TERMINATED"),
                   (OUT, NAME): dict(id="4", status="PENDING"),
                   (OUT, "other"): dict(id="5", status="RUNNING")}
    assert pending == {(Z, LEGACY): "operation-8", (Z, "bmb-enable-new"): "operation-10",
                       (OUT, "other"): "operation-12", (OUT, NAME): "operation-13"}
    assert len(calls) == 4
    for i, (path, params) in enumerate(calls):
        resource = "instances" if i < 2 else "operations"
        expected = dict(fields=inventory.FIELDS[resource], returnPartialSuccess="false",
                        includeAllScopes="true", maxResults="500")
        if i >= 2:
            expected["filter"] = "status != DONE"
        if i % 2:
            expected["pageToken"] = "p+=A"
        assert (path, params) == ("/aggregated/"+resource, expected)
        assert not any(f in params["fields"] for f in
                       ("metadata", "user", "account", "Message", "message", "network", "selfLink"))
    first["items"]["zones/"+Z]["instances"][0].clear()
    assert got[Z, LEGACY] == {"id": "1", "status": "TERMINATED"}


def test_positive_empty_and_unrelated_resources():
    other = page(OPS, operation(targetLink=API+"zones/"+Z+"/disks/"+NAME))
    targets = [("global", "firewalls"), ("regions/us-east5", "subnetworks")]
    for i, (scope, target) in enumerate(targets):
        row = operation(ident=str(i+10), targetLink=ALIAS+scope+"/"+target+"/unrelated")
        del row["zone"]
        if scope != "global":
            row["region"] = API+scope
        other["items"][scope] = {"operations": [row]}
    assert scan(page(INST), other) == ({}, {})
    assert scan(dict(kind=INST, warning=EMPTY, nextPageToken="p"), page(INST),
                dict(kind=OPS, warning=EMPTY)) == ({}, {})


@pytest.mark.parametrize("state", sorted(inventory._POWER))
def test_keep_even_predecessor_and_other_zone(state):
    p = page(INST, machine("bmb-enable-older", z=OUT, status=state), zone=OUT)
    assert scan(p, page(OPS))[0] == {(OUT, "bmb-enable-older"): dict(status=state, id="1")}


@pytest.mark.parametrize("kind", [INST, OPS])
@pytest.mark.parametrize("extra", [
    dict(kind="wrong"), dict(unreachables=["zones/"+OUT]), dict(unreachables=None),
    dict(error={}), dict(warning={"code": "UNREACHABLE"}), dict(items={}), dict(items=[]),
    dict(items={"zones/": {"warning": EMPTY}}), dict(items={"zones/"+Z: {}}),
    dict(items={"zones/asia--south1-a": {"warning": EMPTY}}),
    dict(items={"hidden": {"warning": EMPTY}}), dict(items={"zones/"+Z: {"error": {}}}),
    dict(items={"zones/"+Z: {"warning": {"code": "UNREACHABLE"}}}),
    dict(nextPageToken=""), dict(nextPageToken=None), dict(nextPageToken="a\nb"),
    dict(nextPageToken="x"*2049), dict(nextPageToken=1), dict(partial=True),
])
def test_incomplete_or_malformed_page(kind, extra):
    pages = [page(INST), page(OPS)]
    pages[kind == OPS].update(extra)
    refuse(*pages)


def test_explicit_limits_paging_and_duplicate_scope():
    assert scan(page(INST, nextPageToken="a"), page(INST, machine()), page(OPS))[0]
    refuse(page(INST, nextPageToken="a"), page(INST, nextPageToken="b"),
           page(INST, nextPageToken="a"), page(INST), page(OPS))
    pages = [page(OPS, nextPageToken=str(i)) for i in range(inventory._MAX_PAGES)]
    refuse(page(INST), *pages, page(OPS))
    assert scan(page(INST), *pages[:-1], page(OPS)) == ({}, {})
    rows = [machine("test-"+str(i), str(i+1)) for i in range(501)]
    assert scan(page(INST, *rows[:500]), page(OPS)) == ({}, {})
    refuse(page(INST, *rows), page(OPS))


@pytest.mark.parametrize("changes", [
    dict(zone=API+"zones/"+OUT), dict(zone="zones/"+Z), dict(region=API+"regions/us-east5"),
    dict(id=9), dict(id="0"), dict(id="01"), dict(id=str(2**64)), dict(name="a"*64),
    dict(status=None), dict(status="fake"), dict(name="a/other"), dict(labels=[]),
    dict(labels={"bmb-pilot-node": True}), dict(labels={"bmb-pilot-node": e.NODE+"\n"}),
    dict(labels={"bmb-pilot-node": ""}), dict(labels={"bmb-pilot-node": e.NODE.upper()}),
    dict(metadata={}), dict(error={}),
])
def test_validate_even_other_vms(changes):
    refuse(page(INST, machine("plain") | changes), page(OPS))


@pytest.mark.parametrize("changes", [
    dict(id=False), dict(region=API+"regions/us-east5"), dict(status="failed"), dict(error={}),
    dict(targetId="02"), dict(targetId="9"), dict(httpErrorStatusCode=403), dict(warnings=[{}]),
    dict(name="op/other"), dict(zone=API+"zones/"+OUT), dict(operationType="bulkInsert"),
    dict(operationType="compute.instances.insert", targetLink=API+"zones/"+Z+"/disks/disk"),
    dict(targetLink=API+"zones/"+OUT+"/instances/"+NAME),
    dict(targetLink="https://example.org/"+API+"zones/"+Z+"/instances/"+NAME),
    dict(targetLink=API+"zones/"+Z+"/instances/"+NAME+"?x=1"),
    dict(targetLink=API+"zones/"+Z+"/instances/"), dict(targetLink=None),
    dict(targetLink=API.replace("biomodelbench", "another")+"zones/"+Z+"/instances/"+NAME),
])
def test_uncertain_operations_stop(changes):
    refuse(page(INST, machine()), page(OPS, operation() | changes))


def test_unknown_unseen_insertion_and_ambiguous_identity():
    refuse(page(INST), page(OPS, operation("unknown")))
    hidden = operation("plain", targetId="1", operationType="delete")
    refuse(page(INST, machine()), page(OPS, hidden))
    refuse(page(INST, machine(), nextPageToken="a"), page(INST, machine(ident="2")), page(OPS))
    refuse(page(INST, machine(), nextPageToken="a"), page(INST, machine("x", z=OUT), zone=OUT),
           page(OPS))
    for other in (operation(LEGACY), operation(LEGACY, "3") | dict(name="operation-2"),
                  operation(NAME, "3"), operation(LEGACY, "3", targetId="20")):
        refuse(page(INST), page(OPS, operation(targetId="20"), nextPageToken="a"), page(OPS, other))


@pytest.mark.parametrize("action", ["insert", "compute.instances.insert", "start", "delete"])
def test_unresolved_target_requires_visible_ownership_or_recognized_name(action):
    op = operation("unrelated", operationType=action)
    refuse(page(INST), page(OPS, op))
    assert scan(page(INST, machine("unrelated")), page(OPS, op)) == ({}, {})
    assert scan(page(INST), page(OPS, op | {"status": "DONE"})) == ({}, {})
    assert scan(page(INST), page(OPS, operation(LEGACY, operationType=action))) == (
        {}, {(Z, LEGACY): "operation-2"})


def test_predecessor_is_exact_and_pilot_label_does_not_need_name_prefix():
    rows = page(INST, machine(LEGACY+"-copy"), machine("external", "3", labels=PILOT))
    ops = page(OPS, operation("external", operationType="stop", targetId="3"))
    assert scan(rows, ops) == ({(Z, "external"): {"id": "3", "status": "RUNNING"}},
                               {(Z, "external"): "operation-2"})


def test_opt_in_pending_identity_preserves_incarnation_without_rereading():
    pending = operation(LEGACY, "3", status="RUNNING", targetId="1", operationType="delete")
    pages = [page(INST, machine(LEGACY)), page(OPS, pending, operation())]
    replies = iter(pages)
    visible, details = inventory.scan(lambda path, params: next(replies), identities=True)
    assert not list(replies)
    default_rows, names = scan(*pages)
    pending.clear()
    assert visible == default_rows and names == {k: v[0] for k, v in details.items()}
    assert details == {(Z, LEGACY): ("operation-3", "3", "1", "delete", "RUNNING"),
                       (Z, NAME): ("operation-2", "2", None, "insert", "PENDING")}


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_identity_mode_is_explicit(value):
    calls = []
    with pytest.raises(ValueError):
        inventory.scan(lambda *args: calls.append(args), identities=value)
    assert not calls


@pytest.mark.parametrize("key", ["id", "name", "status", "zone", "operationType", "targetLink"])
def test_missing_row_control(key):
    op = operation()
    del op[key]
    refuse(page(INST), page(OPS, op))
    row = machine()
    if key in row:
        del row[key]
        refuse(page(INST, row), page(OPS))


def test_same_name_two_zones_different_id_and_operation_aliases():
    inst = page(INST, machine())
    inst["items"]["zones/"+OUT] = {"instances": [machine(ident="4", z=OUT)]}
    ops = page(OPS, operation(targetId="1"))
    ops["items"]["zones/"+OUT] = {"operations": [
        operation(ident="5", z=OUT, targetId="4", targetLink=API+"zones/"+OUT+"/instances/"+NAME)
    ]}
    machines, pending = scan(inst, ops)
    assert machines == {(Z, NAME): dict(id="1", status="RUNNING"),
                        (OUT, NAME): dict(id="4", status="RUNNING")}
    assert pending == {(Z, NAME): "operation-2", (OUT, NAME): "operation-5"}


def test_partial_after_real_page_and_early_warning():
    refuse(page(INST, machine(), nextPageToken="p"), page(INST, error={"code": 404}), page(OPS))
    refuse(page(INST, machine()), page(OPS, operation(), nextPageToken="more"),
           page(OPS, unreachables=["regions/us-east5"]))
    refuse(page(INST, machine(), warning=EMPTY), page(OPS))
    refuse(page(INST), page(OPS, operation(), warning=EMPTY))
    refuse(page(INST, machine(), nextPageToken="p"), page(INST, items={"global": {"bad": 1}}),
           page(OPS))
    refuse(page(INST, items={f"regions/area{i}": {"warning": EMPTY} for i in range(2049)}),
           page(OPS))


def test_scoped_ambiguity_and_transport_exception_are_not_empty():
    for kind, row in ((INST, machine()), (OPS, operation())):
        data = page(kind, row)
        data["items"]["zones/"+Z]["warning"] = EMPTY
        refuse(*([data, page(OPS)] if kind == INST else [page(INST), data]))
    marker = "not for diagnostics"

    def get(path, params):
        if path.endswith("operations"):
            raise OSError(marker)
        return page(INST, machine())

    with pytest.raises(ValueError) as exc:
        inventory.scan(get)
    assert marker not in str(exc.value) and exc.value.__context__ is None


@pytest.mark.parametrize("zone", ["europe-west4-ai1a", "us-south1-ai1b"])
def test_observe_ai_zone_even_though_not_approved_for_placement(zone):
    assert scan(page(INST, zone=zone), page(OPS, zone=zone)) == ({}, {})
    current, pending = scan(page(INST, machine(z=zone), zone=zone),
                            page(OPS, operation(z=zone), zone=zone))
    assert current == {(zone, NAME): dict(id="1", status="RUNNING")}
    assert pending == {(zone, NAME): "operation-2"}


@pytest.mark.parametrize("suffix", ["ai0a", "ai1", "1b", "ai-1", "abc", "_ai2b", "ai1a/other"])
def test_reject_non_zonal_names(suffix):
    refuse(page(INST, zone="us-east5-" + suffix), page(OPS))
