"""Only generated authorities, inventories, responses and clocks. No cloud."""
import copy

import pytest

from bmb_eval import enable_lanes as lanes, enable_shared as e
from test_enable_place_once import case, Fixture  # noqa: F401


def configure(f, wave):
    """Exclusive cluster test double, not a provider or a source of permission."""
    f.events, f.observations, f.accepted = [], [], []
    f.mutate = lambda snapshot: snapshot
    f.when_submitted = lambda _: None

    def state(scope, fence):
        assert f.current(scope, fence)
        return dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                    zones=list(wave.ZONES), accepted=copy.deepcopy(f.accepted))

    def prefix(scope, fence):
        f.events.append(("prefix", len(f.calls)))
        return f.mutate(state(scope, fence))

    def start(scope, fence, i, zone, raw, stamp):
        assert f.current(scope, fence) and lanes.digest(state(scope, fence)) == stamp
        f.events.append(("insert", i))
        op = Fixture.insert(f, scope, fence, i, zone, raw)
        body = f.plan[i]["body"]
        f.accepted.append(dict(operation=copy.deepcopy(op), instance=None, body_sha256=lanes.digest(body)))
        f.when_submitted(i)
        return op

    def finish(scope, fence, zone, name):
        assert f.current(scope, fence)
        i = int(name.split("-")[-1])
        assert len(f.calls) == 5 and f.plan[i]["zone"] == zone
        f.events.append(("done", i))
        f.observations.append(i)
        return dict(f.accepted[i]["operation"], status="DONE", targetId=str(200 + i))

    def unexpected(*args):
        pytest.fail("no automatic serial path")

    f.wave_snapshot, f.insert_wave, f.observe = prefix, start, finish
    f.reserve_wave = f.reserve
    f.reserve, f.insert = unexpected, unexpected
    return f


@pytest.fixture
def group(case):  # noqa: F811
    from tools import enable_place_wave as wave

    f = configure(case, wave)
    f.wave = lambda: wave.WavePlacement(f, f)(f.r, f.c, f.plan)
    return f


def test_five_requests_issued_once_before_waiting(group):
    f = group
    assert f.wave() == tuple(f.config["boots"])
    assert f.calls == f.observations == list(range(5))
    assert len(f.receipts) == 5
    assert f.events[:10] == [(op, i) for i in range(5) for op in ("prefix", "insert")]
    assert f.events[10] == ("prefix", 5)
    with pytest.raises(ValueError):
        f.wave()
    assert f.calls == list(range(5))


def test_finished_instance_is_not_issued_or_observed_twice(group):
    f = group

    def arrive(i):
        row = f.accepted[i]
        if i % 2 == 0:
            row["operation"].update(status="DONE", targetId=str(200 + i))
            row["instance"] = dict(name=f.plan[i]["body"]["name"], zone=f.zones[i],
                                   status="RUNNING", id=str(200 + i))

    f.when_submitted = arrive
    assert f.wave() == tuple(f.config["boots"])
    assert f.observations == [1, 3]
    assert f.calls == list(range(5))


def _show_pending(f, i):
    row = f.accepted[i]
    row["operation"]["targetId"] = str(200 + i)
    row["instance"] = dict(name=f.plan[i]["body"]["name"], zone=f.zones[i],
                           status="PENDING", id=str(200 + i))


def test_bound_waiting_vm_can_advance_while_other_requests_are_accepted(group):
    f = group

    def advance(i):
        if i == 0:
            _show_pending(f, i)
        row = f.accepted[0]
        row["instance"]["status"] = ("PENDING", "PENDING", "PROVISIONING", "STAGING", "RUNNING")[i]
        if i:
            row["operation"]["status"] = "DONE" if i == 4 else "RUNNING"

    f.when_submitted = advance
    assert f.wave() == tuple(f.config["boots"])
    assert f.calls == list(range(5)) and f.observations == [1, 2, 3, 4]


@pytest.mark.parametrize("fault", ["no-target", "wrong-id", "done", "drop", "regress"])
def test_pending_vm_still_requires_binding_and_forward_progress(group, fault):
    f = group

    def change(i):
        row = f.accepted[0]
        if i == 0:
            _show_pending(f, i)
            if fault == "no-target":
                del row["operation"]["targetId"]
            elif fault == "wrong-id":
                row["instance"]["id"] = "999"
            elif fault == "done":
                row["operation"]["status"] = "DONE"
            elif fault == "regress":
                row["instance"]["status"] = "PROVISIONING"
        if i == 1:
            if fault == "drop":
                row["instance"] = None
            elif fault == "regress":
                row["instance"]["status"] = "PENDING"

    f.when_submitted = change
    with pytest.raises(ValueError, match="reconcile"):
        f.wave()
    assert f.calls == ([0, 1] if fault in ("drop", "regress") else [0])
    assert not f.observations and not hasattr(f, "receipts")


@pytest.mark.parametrize("fault", [None, "before-ready", "not-ready", "after-ready"])
def test_five_waiting_vms_still_need_both_running_inventories_and_readiness(group, fault):
    f = group

    def waiting(i):
        _show_pending(f, i)
        if i == 4 and fault == "before-ready":
            f.snapshot["zones"][f.zones[i]][-1]["status"] = "PENDING"

    def ready(*args):
        verified = Fixture.ready(f, *args)
        if fault == "after-ready":
            f.snapshot["zones"][f.zones[0]][0]["status"] = "PENDING"
        return verified and fault != "not-ready"

    f.when_submitted = waiting
    f.ready = ready
    if fault is None:
        assert f.wave() == tuple(f.config["boots"])
    else:
        with pytest.raises(ValueError, match="reconcile"):
            f.wave()
    assert f.calls == f.observations == list(range(5))
    assert hasattr(f, "receipts") == (fault != "before-ready")


@pytest.mark.parametrize("edit", [
    lambda d: d.update(complete=False), lambda d: d.update(complete=1),
    lambda d: d.update(project="other"), lambda d: d.update(anchor="other"),
    lambda d: d["zones"].pop(), lambda d: d.update(extra=True),
    lambda d: d["accepted"].reverse(), lambda d: d["accepted"].pop(),
    lambda d: d["accepted"].append(d["accepted"][0]),
    lambda d: d["accepted"][0].update(body_sha256="f" * 64),
    lambda d: d["accepted"][0]["operation"].update(name="other"),
    lambda d: d["accepted"][0]["operation"].update(targetLink="other"),
    lambda d: d["accepted"][0]["operation"].update(error=True),
    lambda d: d["accepted"][0]["operation"].update(status="FAILED"),
    lambda d: d["accepted"][0]["operation"].update(status="DONE", targetId="200"),
    lambda d: d["accepted"][0].update(instance={}),
])
def test_changed_or_incomplete_prefix_stops_before_third(group, edit):
    f = group

    def corrupt(d):
        if len(d["accepted"]) == 2:
            edit(d)
        return d

    f.mutate = corrupt
    with pytest.raises(ValueError, match="reconcile"):
        f.wave()
    assert f.calls == [0, 1]
    assert not f.observations


@pytest.mark.parametrize("fault", ["drop", "regress", "stopped", "vm", "op", "zone", "name", "other"])
def test_never_lose_a_visible_instance(group, fault):
    f = group

    def move(i):
        row = f.accepted[0]
        if i == 0:
            row["operation"].update(status="RUNNING", targetId="200")
            row["instance"] = dict(name=f.plan[0]["body"]["name"], zone=f.zones[0],
                                   status="RUNNING", id="200")
        if i == 1:
            if fault == "drop":
                row["instance"] = None
            elif fault == "regress":
                row["operation"]["status"] = "PENDING"
            elif fault == "other":
                row["operation"]["targetId"] = row["instance"]["id"] = "777"
            else:
                row["instance"].update({
                    "stopped": dict(status="STOPPED"), "vm": dict(id="77"),
                    "op": dict(status="PROVISIONING"), "zone": dict(zone="elsewhere"),
                    "name": dict(name="wrong"),
                }[fault])

    f.when_submitted = move
    with pytest.raises(ValueError):
        f.wave()
    assert f.calls == [0, 1]


@pytest.mark.parametrize("lane", range(5))
@pytest.mark.parametrize("fault", ["reply-lost", "revoked", "expired", "failed"])
def test_stop_on_first_uncertainty_even_if_accepted(group, lane, fault):
    f = group

    def interrupt(i):
        if lane != i:
            return
        if fault == "reply-lost":
            raise TimeoutError
        if fault == "revoked":
            f.revoked = True
        if fault == "expired":
            f.now += 121
            f.elapsed += 121
        if fault == "failed":
            f.accepted[i]["operation"].update(error="capacity")

    f.when_submitted = interrupt
    with pytest.raises(ValueError):
        f.wave()
    assert f.calls == list(range(lane + 1))
    assert not f.observations


@pytest.mark.parametrize("member", ["insert_wave", "reserve_wave", "wave_snapshot"])
def test_no_implicit_group_approval(group, member):
    setattr(group, member, None)
    with pytest.raises(ValueError):
        group.wave()
    assert not group.calls and not hasattr(group, "scope")


@pytest.mark.parametrize("fault", ["repeat-id", "repeat-vm", "late", "unconfirmed", "lost"])
def test_observation_uncertainty_does_not_repeat_requests(group, fault):
    f = group
    previous = f.observe

    def observe(*args):
        op = previous(*args)
        if len(f.observations) == 2:
            if fault == "lost":
                raise TimeoutError
            if fault == "late":
                f.now += 300
                f.elapsed += 300
            if fault == "unconfirmed":
                op["status"] = "RUNNING"
            if fault == "repeat-id":
                op["id"] = "100"
            if fault == "repeat-vm":
                op["targetId"] = "200"
        return op

    f.observe = observe
    with pytest.raises(ValueError):
        f.wave()
    assert f.calls == list(range(5)) and f.observations == [0, 1]
    assert not hasattr(f, "receipts")
