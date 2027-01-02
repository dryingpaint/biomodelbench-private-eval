"""Normal Hub serving, one trusted operator. Local sockets and fictitious data only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from http.client import HTTPConnection
from pathlib import Path
import threading
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from bmb_eval import enable_shared as e, hub, scorer_drain as cut, sealed_launcher
from test_enable_cloud_relay import APPROVAL, REVOKED
from test_enable_intake import event, run_once, standby, switch  # noqa: F401
from test_enable_pool_release import insert

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_supervised_hub as service


def setup(f):
    f.zones = ("us-central1-a", "us-east5-a", "us-central1-a", "us-east5-a", "us-central1-a")
    f.inbox.mkdir(mode=0o700)
    f.signals = []

    def consume(window, zones):
        assert (window, zones) == (f.window, f.zones)
        assert f.store.setting(service._ATTEMPT) and not f.signals
        with f.store.tx():
            f.signals.append("claim")
        return True

    def ready(window, cutoff):
        assert window == f.window and f.now < cutoff < window.enrollment_expires_at
        assert f.readings and not f.trail and not cut.is_held(f.store, e.NODE)
        with f.store.tx():
            f.signals.append("standby")
        return True

    f.sup = SimpleNamespace(consume=consume, standby=ready, current=lambda w, z: (
        (w, z) == (f.window, f.zones) and bool(f.signals) and not f.revoked))
    return service.SupervisedHub(f.store)


def watch(svc, f, read_wave=None, transport=None):
    return svc.watch_once(
        window=f.window, mail=f.mail, control=f.control, change=f.change, retirement=f.retirement,
        authority=f, transport=f if transport is None else transport,
        inbox=f.inbox, outbox=f.outbox, read_wave=read_wave,
        supervisor=f.sup, zones=f.zones)


@contextmanager
def serving(svc, monkeypatch):
    scheduled, disks, stops = [], [], []
    original = svc._server
    finished = threading.Event()

    def local_disk(state, url, bucket):
        assert bucket is None
        disks.append(hub.DiskBlobs(state / "blobs", url))
        return disks[-1]

    def local_server(address, base):
        live = original(address, base)
        disks[0].public_url = f"http://127.0.0.1:{live.server_port}"
        serve = live.serve_forever
        pulse = live.service_actions

        def step():
            if finished.is_set():
                raise KeyboardInterrupt
            pulse()

        live.service_actions = step
        live.serve_forever = lambda: serve(poll_interval=0.01)
        return live

    with monkeypatch.context() as m, ThreadPoolExecutor(max_workers=1) as executor:
        m.setattr(hub.release, "info", lambda _: dict(version="synthetic", commit="0" * 40))
        # Packaging the checkout isn't a prerequisite of loopback HTTP.
        m.setattr(hub, "code_tarball", lambda *args: None)
        m.setattr(hub, "make_blobs", local_disk)

        def register(label, stop):
            scheduled.append(label)
            stops.append(stop)

        m.setattr(hub, "watch_stalled", lambda s, *, stop: register("stalled", stop))
        m.setattr(hub, "every", lambda secs, name, fn, *, stop: register((secs, name), stop))
        m.setattr(sealed_launcher, "loop", lambda s, *, stop: register("sealed", stop))
        m.setattr(svc, "_server", local_server)
        job = executor.submit(svc.serve, host="127.0.0.1", port=0, bucket=None,
                              public_url="http://127.0.0.1:0/", max_bundle_gb=64, launch_sealed=True)
        try:
            online = svc.wait_serving(5)
            if job.done():
                job.result()
            assert online
            assert scheduled == ["sealed", "stalled", (60, "link signing"),
                                 (3600, "abandoned upload cleanup")]
            assert len(set(stops)) == 1 and not stops[0].is_set()
            yield disks[0].public_url
        finally:
            # Also stops a slow-starting server that binds after a timeout.
            finished.set()
            job.result(timeout=5)
    assert not svc.wait_serving(0)
    assert stops[0].is_set()


def test_shutdown_stops_further_maintenance(monkeypatch):
    stop, sweep, due = threading.Event(), threading.Event(), threading.Event()
    scheduled = []
    store = SimpleNamespace(setting=lambda key: {"digest": "synthetic"})
    monkeypatch.setattr(sealed_launcher, "reclaim", lambda s: None)
    monkeypatch.setattr(sealed_launcher, "remove_stopped", lambda s: None)
    monkeypatch.setattr(sealed_launcher.enable_pool_config, "active", lambda s: True)

    def candidates(s, **kwargs):
        due.set()
        stop.wait(5)
        return [(e.NODE, {})]

    monkeypatch.setattr(sealed_launcher, "due", candidates)
    monkeypatch.setattr(sealed_launcher, "_launch_due", lambda *args: scheduled.append(True))
    thread = sealed_launcher.loop(store, stop=stop)
    maintenance = hub.every(3600, "synthetic", sweep.set, stop=stop)
    try:
        assert sweep.wait(3) and due.wait(3)
    finally:
        stop.set()
        thread.join(timeout=3)
        maintenance.join(timeout=3)
    assert not thread.is_alive() and not maintenance.is_alive() and not scheduled


@pytest.mark.parametrize("stage", ["reclaim", "recheck"])
def test_shutdown_during_a_sweep(monkeypatch, stage):
    stop, events = threading.Event(), []

    def record(name):
        events.append(name)
        if name == stage:
            stop.set()

    def due(s, *, digest, only=None):
        record("recheck" if only else "due")
        return [("example", {})]

    def write(*args, **kwargs):
        record("write")

    store = SimpleNamespace(setting=lambda _: {"digest": "example"}, set_setting=write)
    monkeypatch.setattr(sealed_launcher, "reclaim", lambda s: record("reclaim"))
    monkeypatch.setattr(sealed_launcher, "remove_stopped", lambda s: record("remove"))
    monkeypatch.setattr(sealed_launcher.enable_pool_config, "active", lambda s: False)
    monkeypatch.setattr(sealed_launcher.enable_once, "retire", lambda s: record("retire"))
    monkeypatch.setattr(sealed_launcher.enable_once, "placement", lambda *a: nullcontext())
    monkeypatch.setattr(sealed_launcher, "due", due)
    monkeypatch.setattr(sealed_launcher, "approved_image", lambda *a: {})
    monkeypatch.setattr(sealed_launcher, "launch", write)
    thread = sealed_launcher.loop(store, stop=stop)
    thread.join(3)
    assert not thread.is_alive()
    assert events == ["reclaim"] + ([] if stage == "reclaim" else ["remove", "retire", "due", "recheck"])


@pytest.mark.parametrize("value", ["false", 1, 0, None, []])
def test_launch_mode_is_never_inferred(value):
    with pytest.raises(ValueError, match="boolean"):
        hub.serve(None, host="127.0.0.1", port=0, public_url="", bucket=None,
                  max_bundle_gb=1, launch_sealed=value)


def test_stock_entrypoint_preserves_opt_in(tmp_path, monkeypatch):
    args = []
    monkeypatch.setattr(hub, "serve", lambda store, **kw: args.append((store, kw)))
    argv = ["--state", str(tmp_path), "serve", "--port", "0", "--public-url", "http://127.0.0.1/"]
    hub.main(argv)
    hub.main(argv + ["--launch-sealed"])
    assert len(args) == 2
    assert args[0][1]["launch_sealed"] is False and args[1][1]["launch_sealed"] is True
    for store, fields in args:
        assert "server_factory" not in fields
        assert store.setting(service._ATTEMPT) is None


def ordinary(url):
    client = HTTPConnection("127.0.0.1", urlsplit(url).port, timeout=3)
    try:
        client.request("GET", "/v1/tasks")
        response = client.getresponse()
        assert response.status == 401
        response.read()
    finally:
        client.close()


def test_plain_serving_is_not_permission(standby, monkeypatch):  # noqa: F811
    f = standby
    svc = setup(f)
    for _ in range(2):
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
        if not svc._closed.is_set():
            with serving(svc, monkeypatch) as url:
                ordinary(url)
                with pytest.raises(ValueError):
                    svc.serve(host="127.0.0.1", port=0, bucket=None, public_url=url,
                              max_bundle_gb=64, launch_sealed=False)
    assert not f.signals and not f.readings and f.store.setting(service._ATTEMPT) is None


@pytest.mark.parametrize("fault", [
    "stopped", "tick", "fork", "zone", "four", "missing-wave", "missing-transport",
    "bad-mail", "linked", "nested", "nonempty", "broad", "same", "unbound", "foreign-hold",
])
def test_unarmed(standby, monkeypatch, fault):  # noqa: F811
    f = standby
    svc = setup(f)
    with serving(svc, monkeypatch) as url:
        if fault == "stopped":
            svc._closed.set()
        if fault == "tick":
            monkeypatch.setattr(service, "time", SimpleNamespace(monotonic=lambda: float("nan")))
        if fault == "fork":
            svc._pid += 1
        if fault == "zone":
            f.zones = f.zones[:4] + ("europe-west4-c",)
        if fault == "four":
            f.zones = f.zones[:4]
        if fault == "missing-transport":
            f.insert_wave = None
        if fault == "bad-mail":
            f.mail = SimpleNamespace(_role="bmb")
        if fault == "linked":
            alias = f.inbox.with_name("symlink")
            alias.symlink_to(f.inbox)
            f.inbox = alias
        if fault == "nested":
            f.inbox = f.outbox / "another"
            f.inbox.mkdir(mode=0o700)
        if fault == "nonempty":
            (f.inbox / "prior").touch()
        if fault == "broad":
            f.outbox.chmod(0o755)
        if fault == "same":
            f.outbox = f.inbox
        if fault == "unbound":
            f.store.q("DELETE FROM settings WHERE key=?", (service.cutover.enable_once.LAUNCH,))
        if fault == "foreign-hold":
            f.store.set_setting(cut.TASK + e.TASK, "a" * 32)
        with pytest.raises(ValueError):
            watch(svc, f, None if fault == "missing-wave" else lambda: None)
        assert svc._observation._binding is None
        ordinary(url)
    assert not f.signals and not f.calls and not f.trail and not f.readings
    assert f.store.setting(service._ATTEMPT) is None


@pytest.mark.parametrize("fault", [
    "lost-claim", "false-claim", "stale", "active", "late-approval", "prior", "withdraw",
    "false-standby", "lost-standby", "retire", "revoked", "control", "stopped", "rollback",
])
def test_failure_does_not_disturb_old_work_or_auto_retry(standby, monkeypatch, fault):  # noqa: F811
    f, s = standby, standby.store
    svc = setup(f)
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(service.cutover.enable_once.LAUNCH, active)
    insert(s, "running", "assigned")
    insert(s, "waiting")
    original = s.q("SELECT * FROM submissions ORDER BY id")
    consume, control, standby_signal = f.sup.consume, f.control, f.sup.standby

    def claim(*args):
        assert consume(*args)
        if fault == "lost-claim":
            raise RuntimeError("private diagnostic")
        return 1 if fault == "false-claim" else True

    def signal(*args):
        assert standby_signal(*args)
        if fault == "false-standby":
            return 1
        if fault == "lost-standby":
            raise TimeoutError
        if fault == "revoked":
            f.revoked = True
        if fault == "stopped":
            svc._closed.set()
        return True

    def sample(window):
        if fault == "control":
            return None
        if fault == "late-approval":
            f.mem.put(APPROVAL, f.raw)
        if fault == "withdraw":
            f.mem.put(REVOKED, b"stop")
        if fault == "retire":
            f.store.q("DELETE FROM settings WHERE key=?", (service.cutover.enable_once.LAUNCH,))
        if fault == "rollback":
            f.store.q("DELETE FROM settings WHERE key=?", (service._ATTEMPT,))
        reading = control(window)
        return reading._replace(checked_at=f.now - 20) if fault == "stale" else reading

    f.sup.consume, f.sup.standby, f.control = claim, signal, sample
    if fault == "active":
        f.configure(0)
    if fault == "prior":
        f.mem.put(APPROVAL, f.raw)
    with serving(svc, monkeypatch) as url:
        with pytest.raises(ValueError, match="Enable supervision unconfirmed") as error:
            watch(svc, f, lambda: None)
        assert "private" not in str(error.value)
        ordinary(url)
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
    seen = fault in ("revoked", "false-standby", "lost-standby", "stopped")
    assert f.signals == ["claim"] + (["standby"] if seen else [])
    assert not f.trail and not f.calls and not cut.is_held(s, e.NODE)
    assert s.q("SELECT * FROM submissions ORDER BY id") == original
    if fault != "rollback":
        new = service.SupervisedHub(hub.HubStore(s.state))
        with serving(new, monkeypatch):
            with pytest.raises(ValueError):
                watch(new, f, lambda: None)
        assert f.signals.count("claim") == 1


@pytest.mark.parametrize("name", [
    "owner/completion.json", "bmb/lease.json", "bmb/review.json",
    "reviewer/lease.json", "bmb/ack.json",
])
def test_prior_material_is_not_standby(standby, monkeypatch, name):  # noqa: F811
    f = standby
    svc = setup(f)
    f.mem.put(name, b"old")
    with serving(svc, monkeypatch):
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
    assert f.signals == ["claim"] and not f.trail and not cut.is_held(f.store, e.NODE)


@pytest.mark.parametrize("when", ["after_standby", "during_reservation"])
@pytest.mark.parametrize("what", ["inbox", "outbox", "marker", "launch", "unexpected-file"])
def test_pins_survive_waiting_and_reservation(standby, monkeypatch, when, what):  # noqa: F811
    f, s = standby, standby.store
    svc = setup(f)
    insert(s, "queued")
    original = s.q("SELECT * FROM submissions ORDER BY id")
    changed = []

    def mutate():
        changed.append(what)
        if what in ("inbox", "outbox"):
            path = getattr(f, what)
            path.rename(path.with_name("old"))
            path.mkdir(mode=0o700)
        elif what == "unexpected-file":
            (f.inbox / "stale").touch()
        elif what == "marker":
            s.q("DELETE FROM settings WHERE key=?", (service._ATTEMPT,))
        else:
            target = dict(f.initial["enable_target"], id="456")
            s.set_setting(service.cutover.enable_once.LAUNCH, dict(f.initial, enable_target=target))

    publish, reserve = f.on_wait, f.change.reserve

    def wait():
        if f.tick == 5 and when == "after_standby":
            mutate()
        publish()

    def on_claim(*args):
        assert reserve(*args)
        if when == "during_reservation":
            mutate()
        return True

    f.on_wait, f.change.reserve = wait, on_claim
    with serving(svc, monkeypatch) as url:
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
        ordinary(url)
    assert changed == [what] and f.signals == ["claim", "standby"]
    assert f.trail == ([] if when == "after_standby" else ["verified"])
    assert not cut.is_held(s, e.NODE) and not f.calls
    assert s.q("SELECT * FROM submissions ORDER BY id") == original


@pytest.mark.parametrize("fault", ["slow", "approved", "withdrawn", "stop"])
def test_before_signal_refreshes_after_local_read(standby, monkeypatch, fault):  # noqa: F811
    f = standby
    svc = setup(f)
    original = service.cutover._legacy
    views = []

    def survey(*args, **kwargs):
        value = original(*args, **kwargs)
        views.append(value)
        if len(views) == 2:
            if fault == "slow":
                f.watcher.time.sleep(16)
            if fault == "withdrawn":
                f.mem.put(REVOKED, b"withdrawn")
            if fault == "approved":
                f.mem.put(APPROVAL, f.raw)
            if fault == "stop":
                svc._closed.set()
        return value

    monkeypatch.setattr(service.cutover, "_legacy", survey)
    with serving(svc, monkeypatch):
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
    assert len(views) == 2 and f.signals == ["claim"]
    assert not cut.is_held(f.store, e.NODE) and not f.trail and not f.calls


@pytest.mark.parametrize("point", ["delivery", "before_signal", "before_control"])
def test_loss_during_a_read_stops_before_next_action(standby, monkeypatch, point):  # noqa: F811
    f, s = standby, standby.store
    svc = setup(f)
    original = f.mem.get_blob
    happened = []

    def check_mail(name, **kw):
        result = original(name, **kw)
        if point == "delivery" and name == "bmb/ack.json":
            happened.append(name)
            s.q("DELETE FROM settings WHERE key=?", (service._ATTEMPT,))
        if point == "before_signal" and name == APPROVAL and f.readings:
            happened.append(name)
            s.q("DELETE FROM settings WHERE key=?", (service._ATTEMPT,))
        return result

    def stop(path, fd):
        original_same(path, fd)
        if point == "before_control" and f.signals:
            happened.append("stop")
            svc._closed.set()

    original_same = service.relay._same
    monkeypatch.setattr(service.relay, "_same", stop)
    f.mem.get_blob = check_mail
    with serving(svc, monkeypatch):
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
    assert happened and f.signals == ["claim"]
    if point == "before_control":
        assert not f.readings
    assert not f.trail and not f.calls and not cut.is_held(s, e.NODE)


@pytest.mark.parametrize("point", ["retire", "export", "second_insert"])
def test_lost_supervision_after_drain_never_releases_dispatch(standby, monkeypatch, point):  # noqa: F811
    f, s = standby, standby.store
    monkeypatch.setattr(service.intake, "time", f.watcher.time)
    svc = setup(f)
    insert(s, "waiting")
    affected = []

    def lose_marker():
        affected.append(point)
        s.q("DELETE FROM settings WHERE key=?", (service._ATTEMPT,))
        return True

    if point == "retire":
        f.state = lambda: "retired" if lose_marker() else "draining"
    elif point == "export":
        f.approve_export = lambda *args: lose_marker()
    else:
        f.when_submitted = lambda i: lose_marker() if i == 1 else None
    with serving(svc, monkeypatch) as url:
        with pytest.raises(ValueError):
            watch(svc, f, lambda: None)
        ordinary(url)
    assert affected == [point]
    assert f.calls == ([0, 1] if point == "second_insert" else [])
    assert s.q("SELECT status FROM submissions WHERE id='waiting'") == [("queued",)]
    assert not s.q("SELECT 1 FROM enable_lane_claims")
    assert cut.is_held(s, e.NODE) or s.q(
        "SELECT 1 FROM sqlite_master WHERE name=?", (cut.HANDOFF_BARRIER,))
