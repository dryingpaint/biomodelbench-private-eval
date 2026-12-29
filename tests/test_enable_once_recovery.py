"""Failure boundaries for a single authorized validation; no live cloud traffic."""
import json
import time

import pytest
from test_enable_once_lease import case, _ready, _claim

from bmb_eval import enable_once as once, enable_shared as e, sealed_launcher as vm


@pytest.mark.parametrize("change", ["pause", "network", "heartbeat", "uploading", "uploading_final",
                                     "queued", "assigned"])
def test_recheck_after_cloud_probes(case, change):
    store = case.store
    def changed(network, zone, authorize):
        if change == "pause":
            e.set_mode(store, "pause")
        elif change == "network":
            store.set_setting("sealed_network", None)
        elif change == "heartbeat":
            store.q("UPDATE nodes SET last_seen=? WHERE id=?", (time.time(), e.NODE))
        else:
            store.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,kind) "
                    "VALUES ('two','other',?,0,?,'other','agent')", (e.TASK, change))
        authorize()
        pytest.fail("insert would have been admitted")
    case.launch.side_effect = changed
    with pytest.raises(ValueError):
        once.start(store, *case.args)
    assert store.setting(once.LEASE) is None
    assert store.q("SELECT status FROM submissions WHERE id='one'") == [("done",)]
    assert bool(vm.due(store)) == (change == "queued")  # the other customer keeps normal service
    if change in ("uploading", "uploading_final", "queued", "assigned"):
        assert store.q("SELECT status FROM submissions WHERE id='two'") == [(change,)]


def test_reconcile_after_unconfirmed_request_requires_all_absent(case, monkeypatch):
    store = case.store
    def lost(network, zone, authorize):
        assert authorize() is True
        with pytest.raises(ValueError):
            authorize()
        raise ValueError("lost")
    case.launch.side_effect = lost
    with pytest.raises(ValueError, match="lost"):
        once.start(store, *case.args)
    lease = store.setting(once.LEASE)
    with pytest.raises(ValueError):
        once.reconcile(store, "one")
    monkeypatch.setattr(time, "time", lambda: lease["authorized"] + 15_000)
    monkeypatch.setattr(vm, "_project", lambda: e.PROJECT)
    for reply in (None, {}, {"error": {"code": 403}}, {"status": "TERMINATED", "id": "42"}):
        monkeypatch.setattr(vm, "_enable_probe", lambda url: reply)
        with pytest.raises(ValueError):
            once.reconcile(store, "one")
        assert store.setting(once.LEASE) == lease
    urls = []
    def absent(url):
        urls.append(url)
        return {"error": {"code": 404}}
    monkeypatch.setattr(vm, "_enable_probe", absent)
    with pytest.raises(ValueError):
        once.reconcile(store, "wrong")
    once.reconcile(store, "one")
    assert len(set(urls)) == len({z for z, _ in vm.PLACES})
    assert store.setting(once.LEASE) is None
    status, result = store.q("SELECT status,result FROM submissions", one=True)
    assert status == "done" and "metrics" not in json.loads(result)
    assert vm.due(store) == []
    with pytest.raises(ValueError):
        once.start(store, *case.args)
    case.launch.assert_called_once()


def test_invalid_and_late_scores_do_not_become_receipts(case):
    store = case.store
    lease = _ready(case)
    assert _claim(store, time.time())
    result = dict(task=e.TASK, run_id="one", split="validation", bundle_sha256=lease["mid"],
                  status="ok", headline="cell_rank_r", metrics={"cell_rank_r": 0, "cell_mae": 1},
                  contract_version=7)
    for changes in (dict(counted=False), dict(improved=False), dict(contract_version=7.0),
                    dict(metrics={}), dict(headline="other"), dict(withheld=True),
                    dict(metrics={"cell_rank_r": False, "cell_mae": 1}),
                    dict(metrics={"cell_rank_r": 1.2, "cell_mae": 0}),
                    dict(metrics={"cell_rank_r": 0, "cell_mae": -1}),
                    dict(metrics={"cell_rank_r": float("nan"), "cell_mae": 0})):
        assert not once.complete(store, "one", e.NODE, {**result, **changes})
    store.set_setting(once.LAUNCH, dict(store.setting(once.LAUNCH), removed=time.time()))
    assert not once.complete(store, "one", e.NODE, result)
    once.retire(store)
    assert not once.complete(store, "one", e.NODE, result)
    assert "metrics" not in json.loads(store.q("SELECT result FROM submissions", one=True)[0])


def test_unopened_bundle_refusal_does_not_poison_following_work(case):
    store = case.store
    _ready(case)
    assert _claim(store, time.time())
    error = dict(run_id="one", status="error", error={"code": "infra_error", "message": "not for export"})
    assert once.complete(store, "one", e.NODE, error)
    assert once.complete(store, "one", e.NODE, error)
    result = store.q("SELECT result FROM submissions", one=True)[0]
    assert "not for export" not in result and "metrics" not in json.loads(result)
    store.set_setting(once.LAUNCH, dict(store.setting(once.LAUNCH), removed=time.time()))
    once.retire(store)
    with once.placement(store, e.NODE):
        assert store.setting(once.LEASE) is None


def test_expired_cleanup_backoff_after_confirmed_removal_is_harmless(case):
    live = case.store.setting(once.LAUNCH)
    case.store.set_setting(once.LAUNCH, dict(live, cleanup_retry_after=live["removed"] + 1))
    with pytest.raises(ValueError):
        once.start(case.store, *case.args)
    case.store.set_setting(once.LAUNCH, dict(live, cleanup_retry_after=live["removed"] - 1))
    _ready(case)
    assert _claim(case.store, time.time())


def test_legacy_lookalike_can_rotate_but_not_activate(case):
    name = once.PREFIX + "legacy"
    case.store.q("INSERT INTO agents(name,token_sha256,kind) VALUES (?,?,'agent')", (name, "old"))
    assert case.store.agent(case.store.add_agent(name)) == name
    assert not once.reserved(name)
    with pytest.raises(ValueError):
        once.start(case.store, case.args[0], "one", "0" * 64, case.args[3])
    case.launch.assert_not_called()


def test_successful_response_with_error_body_does_not_prove_absence(monkeypatch):
    import io
    monkeypatch.setattr(vm, "_token", lambda: "synthetic")
    monkeypatch.setattr(vm.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b'{"error":{"code":404}}'))
    url = f"{vm.API}/projects/{e.PROJECT}/zones/{vm.PLACES[0][0]}/instances/{vm.instance_name(e.NODE)}"
    assert vm._enable_probe(url) is None
