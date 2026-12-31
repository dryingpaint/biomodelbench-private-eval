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
