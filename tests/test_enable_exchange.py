"""Complete synthetic swap → authenticated receipt → five ready → unpause.

Same released Hub and worker protocol. Fake authorization, storage, transport
and time; no credential, VM, model, provider data or cloud access.
"""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from bmb_eval import enable_once, enable_placement, enable_pool_config as pool, enable_shared as e
from bmb_eval import scorer_drain as cut, sealed_launcher as vm
from bmb_eval.hub import HubStore
from test_enable_handoff import fake_polls
import test_enable_partner as partner
from test_enable_partner import evidence, observer, offline, record  # noqa: F401
from test_enable_pool_release import insert
from test_enable_place_once import Fixture
from test_enable_swap import fixture_pins, owner, swap  # noqa: F401
from test_scorer_drain import setup_enable


@pytest.fixture
def exchange(owner, tmp_path, monkeypatch):  # noqa: F811
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_exchange as bridge, enable_handoff as op, enable_place_once as place

    def block(*args, **kwargs):
        pytest.fail("must not use any real transport")

    for name in ("_token", "_call", "launch", "_wait", "_enable_wait", "_enable_delete"):
        monkeypatch.setattr(vm, name, block)
    s = HubStore(tmp_path / "hub")
    setup_enable(s, monkeypatch)
    insert(s, "prior")
    insert(s, "complete", "done")
    ticket = cut.prepare_enable_pool(s)
    cfg = dict(partner.PLAN, generation=ticket)
    manifest = pool.canonical(cfg).encode()
    monkeypatch.setattr(partner, "MANIFEST", manifest)
    Path(partner.kit.FILE).write_bytes(manifest)
    h = cut.enable_pool_fingerprint(s, ticket, cfg)
    bindings = dict(generation=ticket, hub_fingerprint=h, manifest_sha256=partner.sha(manifest))
    for kind in ("retirement", "readiness"):
        path = Path(kind + ".json")
        data = dict(json.loads(path.read_bytes()), generation=ticket, hub_fingerprint=h,
                    manifest_sha256=bindings["manifest_sha256"])
        path.write_bytes(partner.kit.canonical(data))
        bindings[kind + "_sha256"] = partner.sha(path.read_bytes())
    review = Path("review.json")
    review.write_bytes(partner.kit.canonical(dict(json.loads(review.read_bytes()), **bindings)))
    owner.prompts[0] = partner.sha(review.read_bytes())

    f = Fixture()
    f.owner = owner
    f.calls, f.revoked, f.config = [], False, cfg
    f.zones = tuple(place.ZONES[i % len(place.ZONES)] for i in range(5))
    f.snapshot = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                      zones={z: [] for z in place.ZONES}, pending=[])
    f.directory = tmp_path / "inbox" / ticket
    f.directory.mkdir(mode=0o700, parents=True)
    f.path = f.directory / bridge.FILE
    f.nready = 5
    f.phases = []
    f.authorize = True
    f.sent = False
    f.store, f.handoff = s, op
    f.validate = lambda raw: raw
    f.monitoring = lambda r: r == f.request and not f.revoked
    f.still_authorized = lambda r, c, phase: f.monitoring(r)
    f.initial_polls = lambda r, c: fake_polls(op, s, r, c)
    f.authenticate = lambda r, raw: (f.authorize and f.monitoring(r)
                                     and raw == Path(swap.DONE).read_bytes())
    f.initial_inventories = lambda r, c: dict(
        checked_at=int(swap.time.time()), manifest_sha256=r.manifest_sha256,
        receipt_sha256=c.receipt_sha256,
        lanes=[dict(lane=i, boot=boot, empty=True, contract={e.TASK: enable_once.CONTRACT})
               for i, boot in enumerate(cfg["boots"])],
    )

    def verify(r, c, phase):
        assert r == f.request and c.receipt_sha256 == partner.sha(f.path.read_bytes())
        f.phases.append(phase)
        if phase == "placement":
            f.plan = enable_placement.plan(s, zones=f.zones)
        return True

    def ready(scope, fence, identities):
        assert Fixture.ready(f, scope, fence, identities)
        assert s.q("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=?", (op._BARRIER,))
        for i in range(f.nready):
            s.q("INSERT INTO enable_lane_hello VALUES (?,?,?,1)",
                (i, f.request.manifest_sha256, swap.time.time()))
        return True

    def arrive(delay):
        # The Hub starts watching FIRST. On its first poll interval simulate
        # the separate owner's CLI, then delivery by the approved relay.
        assert not f.sent and op.status(s, f.request) == "polling"
        assert cut.is_held(s, e.NODE) and not s.setting(pool.SETTING)
        insert(s, "during")
        owner.elapsed += delay
        owner.go()
        raw = f.validate(Path(swap.DONE).read_bytes())
        f.path.write_bytes(raw)
        f.path.chmod(0o600)
        f.sent = True

    f.ready, f.verify_current = ready, verify
    clock = SimpleNamespace(time=swap.time.time, monotonic=swap.time.monotonic, sleep=arrive)
    monkeypatch.setattr(op, "time", clock)
    monkeypatch.setattr(place, "time", clock)
    f.request = op.arm(s, ticket, cfg, fingerprint=h, review_sha256=owner.prompts[0],
                       manifest_sha256=partner.sha(manifest),
                       expires_at=json.loads(review.read_bytes())["expires_at"], zones=f.zones)
    f.go = lambda: bridge.watch(s, f.request, inbox=f.directory.parent, authority=f, transport=f)
    return f


@pytest.mark.parametrize("case", [
    "gpu", "disk", "unavailable", "other-generation", "other-worker", "other-owner",
    "same-poll", "typo", "early", "timeout", "future", "stale", "number", "incomplete",
    "lost", "after-fresh-hello", "escapes-at-commit",
    "no-busy", "bad-busy", "double-busy", "wrong-busy-type", "slow-poll-read",
])
def test_five_heartbeats_require_five_actual_ready_polls(exchange, case):
    f = exchange
    previous = f.initial_polls

    def observed(r, c):
        if case == "slow-poll-read":
            f.owner.elapsed += 30
        reports = previous(r, c)
        assert len(reports) == 5
        if case in ("gpu", "disk"):
            return reports[:-1]  # Last worker did not get past its local checks.
        if case == "lost":
            raise TimeoutError
        one = reports[-1]
        change = {
            "unavailable": dict(status=503),
            "no-busy": dict(busy_headers=()),
            "bad-busy": dict(busy_headers=("yes",)),
            "double-busy": dict(busy_headers=("0", "0")),
            "wrong-busy-type": dict(busy_headers=(0,)),
            "other-generation": dict(ticket="9" * 32),
            "other-worker": dict(boot=reports[0].boot),
            "other-owner": dict(receipt_sha256="8" * 64),
            "same-poll": dict(poll=reports[0].poll),
            "typo": dict(poll="not a poll"),
            "early": dict(requested_at=one.hello_at - 1),
            "timeout": dict(returned_at=one.requested_at - 1),
            "future": dict(returned_at=one.returned_at + 1),
            "stale": dict(hello_at=one.hello_at - 30, requested_at=one.requested_at - 30),
            "number": dict(status=204.0), "incomplete": dict(lane=True),
        }
        if case == "after-fresh-hello":
            f.owner.elapsed += 1
            f.store.q("UPDATE enable_lane_hello SET seen=seen+1 WHERE lane=4")
        return reports[:-1] + (one._replace(**change.get(case, {})),)

    approved = f.still_authorized

    def lease(r, c, phase):
        if case == "escapes-at-commit" and phase == "ready":
            # Advance on final guard, after the earlier fresh observation.
            lease.calls += 1
            if lease.calls == 2:
                f.owner.elapsed += 30
        return approved(r, c, phase)

    lease.calls = 0
    f.still_authorized, f.initial_polls = lease, observed
    with pytest.raises(ValueError):
        f.go()
    if case == "escapes-at-commit":
        assert lease.calls == 2
    assert f.calls == list(range(5))
    assert f.store.q("SELECT COUNT(*) FROM enable_lane_hello WHERE accepting=1") == [(5,)]
    assert f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    assert not f.store.q("SELECT 1 FROM submissions WHERE status='assigned'")


def test_no_live_poll_verifier_no_handoff(exchange):
    f = exchange
    del f.initial_polls
    with pytest.raises(ValueError):
        f.go()
    assert not f.calls and not f.sent and f.handoff.status(f.store, f.request) == "armed"


@pytest.mark.parametrize("failure", [
    "none", "authorization", "missing", "denied", "truthy", "lost", "inventory", "intake",
])
def test_wave_handoff_stays_held_until_five_ready(exchange, failure):
    from tools import enable_exchange, enable_place_wave
    from test_enable_place_wave import configure

    f = configure(exchange, enable_place_wave)
    if failure != "missing":
        f.wave_approved = lambda r: ({"truthy": 1, "denied": False}.get(failure, r == f.request))

    def handoff():
        return enable_exchange.watch_wave(f.store, f.request, inbox=f.directory.parent,
                                          authority=f, transport=f)

    if failure == "none":
        receipt = handoff()
        assert receipt.receipt_sha256 == partner.sha(Path(swap.DONE).read_bytes())
        assert f.handoff.status(f.store, f.request) == "completed"
        assert f.calls == f.observations == list(range(5))
        assert f.store.q("SELECT id,status FROM submissions ORDER BY id") == [
            ("complete", "done"), ("during", "queued"), ("prior", "queued")]
        assert not f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
        return
    if failure in ("authorization", "missing", "denied", "truthy"):
        if failure == "authorization":
            f.reserve_wave = None
        with pytest.raises(ValueError):
            handoff()
        assert f.handoff.status(f.store, f.request) == "armed" and not f.sent
        return

    def disrupt(i):
        if failure == "lost" and i == 2:
            raise TimeoutError
        if failure == "inventory" and i == 3:
            f.accepted[1]["body_sha256"] = "f" * 64

    f.when_submitted = disrupt
    if failure == "intake":
        f.initial_polls = lambda *_: ()
    with pytest.raises(ValueError):
        handoff()
    assert f.calls == list(range({"lost": 3, "inventory": 4, "intake": 5}[failure]))
    assert f.handoff.status(f.store, f.request) == "placing"
    assert f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    assert not f.store.q("SELECT 1 FROM submissions WHERE status='assigned'")


def test_operator_observes_exact_automatic_owner_receipt(exchange):
    f = exchange
    receipt = f.go()
    assert f.phases == ["completion", "release", "placement", "ready"]
    assert f.sent and f.calls == list(range(5))
    assert receipt.receipt_sha256 == partner.sha(Path(swap.DONE).read_bytes())
    assert f.handoff.status(f.store, f.request) == "completed"
    assert not f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    assert f.store.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("complete", "done"), ("during", "queued"), ("prior", "queued")]
    with pytest.raises(ValueError):
        f.go()
    assert f.calls == list(range(5))


@pytest.mark.parametrize("corrupt", [
    lambda raw: raw + b"\n",
    lambda raw: raw[:-1] + b',"verified_at":1}',
    lambda raw: b"not json",
    lambda raw: b"x" * 1025,
    lambda raw: partner.kit.canonical(dict(json.loads(raw), review_sha256="f"*64)),
    lambda raw: partner.kit.canonical(dict(json.loads(raw), verified_at=partner.NOW - 5)),
    lambda raw: partner.kit.canonical(dict(json.loads(raw), image_digest="sha256:" + "a"*64)),
])
def test_wrong_or_stale_copy_keeps_hold(exchange, corrupt):
    f = exchange
    f.validate = corrupt
    with pytest.raises(ValueError):
        f.go()
    assert not f.calls and cut.is_held(f.store, e.NODE)


@pytest.mark.parametrize("unsafe", ["unsigned", "prior", "permission", "link", "revoked", "not-ready"])
def test_no_trust_in_folder_or_partial_fleet(exchange, unsafe):
    f = exchange
    if unsafe == "unsigned":
        f.authorize = False
    elif unsafe == "prior":
        f.path.write_bytes(b"stale")
        f.path.chmod(0o600)
    elif unsafe == "permission":
        f.directory.chmod(0o755)
    elif unsafe == "link":
        f.path.symlink_to(f.directory / "no-target")
    elif unsafe == "revoked":
        f.revoked = True
    else:
        f.nready = 4
    with pytest.raises(ValueError):
        f.go()
    if unsafe == "not-ready":
        assert f.calls == list(range(5))
        assert f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    else:
        assert not f.calls and cut.is_held(f.store, e.NODE)
    assert not f.store.q("SELECT 1 FROM submissions WHERE status='assigned'")


@pytest.mark.parametrize("mutate", [
    lambda p: p["lanes"][0].update(empty=False),
    lambda p: p["lanes"][2].update(contract={}),
    lambda p: p["lanes"][1].update(empty=1),
    lambda p: p["lanes"].pop(),
    lambda p: p.update(checked_at=p["checked_at"]-40),
    lambda p: p.update(receipt_sha256="f"*64),
])
def test_green_heartbeat_cannot_replace_inventory(exchange, mutate):
    f = exchange
    original = f.initial_inventories

    def changed(r, c):
        proof = original(r, c)
        mutate(proof)
        return proof

    f.initial_inventories = changed
    with pytest.raises(ValueError):
        f.go()
    assert f.calls == list(range(5))
    assert f.store.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    assert not f.store.q("SELECT 1 FROM submissions WHERE status='assigned'")
