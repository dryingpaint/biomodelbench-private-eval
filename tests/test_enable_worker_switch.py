"""A synthetic approval and the same five local worker processes through settlement."""
from contextlib import closing, ExitStack
import time
from types import SimpleNamespace

import pytest

from bmb_eval import enable_pool_config as pool, enable_shared as e, hub, scorer_drain as cut
import test_enable_cutover as cutover
from test_enable_cloud_relay import ACK
from test_enable_intake import Fixture, _drained, _server, flow, h, intake
from test_enable_intake import event, run_once, standby, switch  # noqa: F401
from test_enable_ledger import seeded
from test_enable_place_once import FENCE
from test_enable_pool_release import insert
from test_enable_process_flow import _bootstrap, _children, _schema, _settle_wave
import test_enable_supervised_hub as supervisor
from test_scorer_drain import submit


@pytest.mark.parametrize("supervised", [False, True])
def test_one_decision_to_five_process_settlement(standby, tmp_path, monkeypatch, supervised):  # noqa: F811
    f, store = standby, standby.store
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    monkeypatch.setattr(intake, "time", f.watcher.time)
    clock = SimpleNamespace(time=f.watcher.time.time, strftime=time.strftime, gmtime=time.gmtime)
    monkeypatch.setattr(hub, "time", clock)
    if supervised:
        svc = supervisor.setup(f)
        ob = svc._observation
        server = supervisor.serving(svc, monkeypatch)
    else:
        ob = intake.Observation()
        server = _server(store, ob)
    sealed, seed = seeded(tmp_path, "earlier")
    freeze = f.change.frozen_plan
    current = dict(f.initial)
    del current["removed"]
    store.set_setting(intake.enable_once.LAUNCH, current)

    def finish_existing():
        assert cut.is_held(store, e.NODE) and not f.calls
        if len(f.samples) == 1:
            with store.tx() as db:
                assert cut.record_result(db, "in-progress", e.NODE, {"original": True})
            return "draining"
        store.set_setting(intake.enable_once.LAUNCH, dict(f.initial, removed=f.now))
        return "retired"

    def bind_seed(*args):
        freeze(*args)
        f.config.update(seed_generation=seed["seed_generation"], seed_sha256=seed["seed_sha256"])
        return pool.canonical(f.config)

    def arrive(s, name):
        # Replace the fixture's placeholder with a real sixth commit under the hold.
        assert s is store and name == "during" and cut.is_held(store, e.NODE)
        ids.append(submit(url, blobs, token, "twin", e.TASK))

    def ready(scope, fence, identities):
        assert Fixture.ready(f, scope, fence, identities)
        assert not store.q("SELECT 1 FROM enable_lane_hello")
        f.reader = _bootstrap(store, url, token, sealed, f.config)
        f.command = children.enter_context(_children(tmp_path, url, sealed, f.config))
        delivered.update(f.command("paused"))
        _drained(ob)
        assert ob.polls(scope, fence) is None
        following = f.command("paused")
        assert len({p.poll for wave in (delivered, following) for p in wave.values()}) == 10
        _drained(ob)
        rows = ob.polls(scope, fence)
        assert len(rows) == 5
        assert [row.boot for row in rows] == f.config["boots"]
        assert all(row.status == 204 and row.busy_headers == ("1",) for row in rows)
        assert f.current(scope, fence) and identities == f.receipts
        assert h.status(store, f.r) == "placing"
        assert not store.q("SELECT 1 FROM enable_lane_claims")
        queued = dict(store.q("SELECT id,created FROM submissions WHERE status='queued'"))
        assert len(queued) == 6 and set(queued) == set(ids)
        assert max(queued[sid] for sid in ids[:5]) < queued[ids[-1]]
        return True

    def read_wave():
        assert f.current(f.scope, FENCE)
        # Only the first replies (confirmed by the following GETs) supply poll
        # evidence. Placement, attestation and GPU checks are synthetic here.
        workers = tuple(
            intake.Worker(p.lane, p.boot, f.zones[i], str(200 + i), str(100 + i),
                          h.DIGEST, intake.enable_once.CONTRACT, p.poll, p.busy,
                          True, True, True, True)
            for i, p in sorted(delivered.items())
        )
        now = f.watcher.time.time()
        wave = intake.Wave(scope_sha256=intake.wave_id(f.scope, FENCE), observed_at=now,
                           expires_at=min(f.scope.ready_by, now + 25), workers=workers)
        checks.append(wave)
        return wave

    with server as url, ExitStack() as children:
        _schema(store, tmp_path, monkeypatch, url, h.DIGEST)
        history = store.q("SELECT * FROM submissions ORDER BY id")
        insert(store, "in-progress", "assigned")
        blobs = hub.DiskBlobs(store.state / "blobs", url)
        token = store.add_agent("agent", evaluations=30)
        ids = [submit(url, blobs, token, "twin", e.TASK) for _ in range(5)]
        checks, delivered = [], {}
        monkeypatch.setattr(cutover, "insert", arrive)
        f.state = finish_existing
        f.change.frozen_plan, f.ready = bind_seed, ready
        if supervised:
            result = supervisor.watch(svc, f, read_wave)
            assert f.signals == ["claim", "standby"] and ob._invalid.is_set()
            supervisor.ordinary(url)
        else:
            verified = intake.IntakeAuthority(f, ob, read_wave=read_wave)
            with closing(ob):
                result = flow.wait_once(store, mail=f.mail, window=f.window, control=f.control,
                                        change=f.change, authority=verified, transport=f,
                                        retirement=f.retirement, inbox=f.inbox, outbox=f.outbox)
        assert result.receipt_sha256 == f.kit.sha(f.receipt)
        assert len(checks) == f.names().count(ACK) == 1 and h.status(store, f.r) == "completed"
        assert not cut.is_held(store, e.NODE)
        assert not store.q("SELECT 1 FROM sqlite_master WHERE name=?", (h._BARRIER,))
        _settle_wave(f.command, f.reader, ids)
        assert store.q("SELECT status,json_extract(result,'$.original') FROM submissions "
                       "WHERE id='in-progress'") == [("done", 1)]
        assert store.q("SELECT * FROM submissions WHERE id IN ('prior','parked') ORDER BY id") == history
