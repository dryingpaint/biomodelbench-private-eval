"""Synthetic on-disk reservations. No HTTP or cloud access."""
import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import ANY, Mock

import pytest
from test_enable_shared import install_fixture
from test_hub_store import _bundle, _upload

from bmb_eval import enable_flex, enable_once as once, enable_shared as e, sealed_launcher as vm
from bmb_eval.blobs import manifest_id
from bmb_eval.hub import DiskBlobs, HubStore

ZONE, OTHER = [z for z, m in vm.PLACES if m == "FLEX_START"][:2]
TARGET = {"zone": ZONE, "id": "42"}


@pytest.fixture
def case(tmp_path, monkeypatch):
    store = HubStore(tmp_path)
    install_fixture(store)
    for key in ("_project", "_token", "_call", "launch"):
        monkeypatch.setattr(vm, key, lambda *a, **kw: pytest.fail("unexpected cloud access"))
    launch = Mock(return_value={"zone": ZONE, "model": "FLEX_START", "place": 0,
                                "name": vm.instance_name(e.NODE), "enable_target": TARGET})
    monkeypatch.setattr(enable_flex, "start_once", launch)
    store.set_setting("sealed_network", once.NETWORK)
    launch.side_effect = lambda network, zone, authorize: authorize() and launch.return_value
    files, contract = '{"score.py":"fixture"}', '{"version":7}'
    monkeypatch.setattr(e, "V7_PACKAGE_SHA256", hashlib.sha256(files.encode()).hexdigest())
    monkeypatch.setattr(once, "CONTRACT", hashlib.sha256(contract.encode()).hexdigest())
    store.q("UPDATE enrollments SET version=7,files=?", (files,))
    store.q("UPDATE node_tasks SET contract=?", (contract,))
    now = time.time()
    store.q("UPDATE nodes SET accepting=1,last_seen=?", (now - 600,))
    store.set_setting(once.LAUNCH, dict(at=now - 3600, removed=now - 300, zone=ZONE,
                                       enable_target=dict(TARGET, id="41"), digest=e.DIGEST,
                                       shared_enable_v6=True, pilot_project=e.PROJECT))
    e.set_mode(store, "activate")
    manifest, contents = _bundle()
    mid = manifest_id(manifest)
    monkeypatch.setattr(once, "MANIFEST", mid)
    store.q("INSERT INTO manifests VALUES (?,?)", (mid, json.dumps(manifest)))
    store.add_agent(once.PREFIX + mid, 1, "baseline")
    store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,kind) "
            "VALUES ('one',?,?,?,'uploading',?,'baseline')", (once.PREFIX + mid, e.TASK, now, mid))
    blobs = DiskBlobs(tmp_path / "blobs", "")
    _upload(blobs, contents)
    return SimpleNamespace(store=store, args=(blobs, "one", mid, ZONE), launch=launch)


@pytest.mark.parametrize("reason", ["incomplete", "paused", "duplicate", "queued", "assigned", "stale"])
def test_refuse_before_spending(case, reason, tmp_path):
    store, (blobs, sid, mid, zone) = case.store, case.args
    if reason == "incomplete":
        blobs = DiskBlobs(tmp_path / "empty", "")
    elif reason == "paused":
        e.set_mode(store, "pause")
    elif reason == "stale":
        store.q("UPDATE submissions SET created=created-901")
    else:
        agent, status = (once.PREFIX + mid, "uploading") if reason == "duplicate" else ("other", reason)
        store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,kind) "
                "VALUES ('two',?,?,0,?,?,'baseline')", (agent, e.TASK, status, mid))
    with pytest.raises(ValueError):
        once.start(store, blobs, sid, mid, zone)
    assert store.setting(once.LEASE) is None
    assert store.q("SELECT status FROM submissions WHERE id='one'") == [("uploading",)]
    case.launch.assert_not_called()


def test_lost_insert_response_fences_other_placements_even_after_restart(case):
    store = case.store
    other = HubStore(store.state)

    def lost(*args):
        assert args[2]() is True
        assert other.q("SELECT status FROM submissions") == [("once_starting",)]
        assert other.setting(once.LEASE)["sid"] == "one"
        with pytest.raises(ValueError, match="already in progress"):
            with once.placement(other, e.NODE):
                pytest.fail("competing placement")
        raise ValueError("unconfirmed")

    case.launch.side_effect = lost
    with pytest.raises(ValueError, match="unconfirmed"):
        once.start(store, *case.args)
    reopened = HubStore(store.state)
    lease = reopened.setting(once.LEASE)
    assert not lease.get("target")
    once.retire(reopened)
    with pytest.raises(ValueError):
        once.start(reopened, *case.args)
    with pytest.raises(ValueError):
        with once.placement(reopened, e.NODE):
            pytest.fail("ambiguous placement retried")
    assert reopened.setting(once.LEASE) == lease
    assert reopened.budget(once.PREFIX + lease["mid"]) == (1, 1)
    case.launch.assert_called_once_with(once.NETWORK, ZONE, ANY)


def _claim(store, now):
    with store.tx() as db:
        return once.claim(db, once._setting(db, once.LEASE), {}, now)


def boot_status(at=None):
    """fe5ea8c6 confidential.say() reports whole-second stage clocks."""
    at = round(time.time() if at is None else at)
    return {
        "unsealed": dict(step="unsealed", at=at, tasks=[e.TASK], state_restored=True),
        "selftest": dict(step="selftest", at=at, task=e.TASK, failed=0),
        "running": dict(step="running", at=at, requeued=0, lost_on_restart=0),
    }


def _hello(store, status):
    store.q("UPDATE nodes SET status=? WHERE id=?", (json.dumps(status), e.NODE))
    once.hello(store, dict(accepting=True, held=[], tasks={e.TASK: {"version": 7}}, status=status))


def _ready(case):
    once.start(case.store, *case.args)
    _hello(case.store, boot_status())
    return case.store.setting(once.LEASE)


def test_hello_before_insert_confirmation_does_not_mutate_or_arm_lease(case):
    store = case.store
    result = case.launch.return_value

    def early(network, zone, authorize):
        assert authorize()
        before = store.setting(once.LEASE)
        assert "target" not in before
        _hello(store, boot_status())
        assert store.setting(once.LEASE) == before
        return result

    case.launch.side_effect = early
    once.start(store, *case.args)
    assert not _claim(store, time.time())
    _hello(store, boot_status())
    assert _claim(store, time.time())


def test_only_recent_hello_not_recent_polls_and_same_boot_can_claim(case):
    store = case.store
    lease = _ready(case)
    stamp = lease["hello"]["at"]
    store.q("UPDATE nodes SET last_seen=? WHERE id=?", (stamp + 60, e.NODE))
    assert not _claim(store, stamp - 1)
    assert not _claim(store, stamp + 60)
    live = store.setting(once.LAUNCH)
    store.set_setting(once.LAUNCH, dict(live, at=live["at"] + 1))
    assert not _claim(store, stamp + 2)
    store.set_setting(once.LAUNCH, live)
    store.q("UPDATE nodes SET status='{}' WHERE id=?", (e.NODE,))
    assert not _claim(store, stamp + 2)
    _hello(store, boot_status())
    assert _claim(store, time.time())


def test_only_one_claim_even_after_reopen_or_expiry(case):
    store = case.store
    lease = _ready(case)
    assert not _claim(store, lease["expires"])
    e.set_mode(store, "pause")
    assert not _claim(store, lease["started"] + 1)
    e.set_mode(store, "activate")
    gate = Barrier(2, timeout=5)

    def race(peer):
        gate.wait()
        return _claim(peer, lease["hello"]["at"] + 1)

    with ThreadPoolExecutor(2) as pool:
        rows = list(pool.map(race, [store, HubStore(store.state)]))
    assert [row[0] for batch in rows for row in batch] == ["one"]
    reopened = HubStore(store.state)
    assert not _claim(reopened, lease["hello"]["at"] + 2)
    assert vm.reclaim(reopened, now=lease["expires"] + 3600) == 0
    assert reopened.q("SELECT status,node_id FROM submissions") == [("once_claimed", e.NODE)]
    assert vm.due(reopened, now=lease["expires"] + 3600) == []
    case.launch.assert_called_once()


@pytest.mark.parametrize("finished", [False, True])
def test_retire_only_after_removal_of_exact_target_and_preserve_success(case, finished):
    store = case.store
    lease = _ready(case)
    live = store.setting(once.LAUNCH)
    assert _claim(store, time.time())
    success = dict(task=e.TASK, run_id="one", split="validation", bundle_sha256=lease["mid"],
                   status="ok", headline="cell_rank_r",
                   metrics={"cell_rank_r": 0, "cell_mae": 1}, contract_version=7)
    if finished:
        assert once.complete(store, "one", e.NODE, success)
    removed = dict(live, removed=time.time())
    before = store.q("SELECT status,result FROM submissions")
    for wrong in [live, dict(removed, removed=lease["started"] - 1),
                  dict(removed, pilot_project="wrong"),
                  dict(removed, enable_target=dict(TARGET, id="43")),
                  dict(removed, enable_target=dict(TARGET, zone=OTHER)), dict(removed, zone=OTHER)]:
        store.set_setting(once.LAUNCH, wrong)
        once.retire(store)
        assert store.setting(once.LEASE) == lease, wrong
        assert store.q("SELECT status,result FROM submissions") == before
    store.set_setting(once.LAUNCH, removed)
    once.retire(store)
    assert store.setting(once.LEASE) is None
    status, result = store.q("SELECT status,result FROM submissions", one=True)
    assert status == "done"
    if finished:
        assert json.loads(result) == success
    else:
        assert json.loads(result)["error"]["code"] == "infra_error"
        assert "metrics" not in json.loads(result)
        assert not once.complete(store, "one", e.NODE, success)
