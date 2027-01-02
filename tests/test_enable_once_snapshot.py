"""Offline: fake provider, opaque synthetic bytes and independent local decisions."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from bmb_eval import enable_pool_config as pool, enable_shared as e, scorer_drain as cut
import test_enable_provider_io as sdk
from test_enable_cutover import switch  # noqa: F401
from test_enable_deferred import event  # noqa: F401
from test_enable_pool_release import insert

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import approve as kit, once
    from tools import enable_once_snapshot as snap


evidence, record, api, cloud = sdk.evidence, sdk.record, sdk.api, sdk.cloud
STOP = "Enable snapshot unconfirmed"


def _expected(c, receipt):
    return snap.Handle(*receipt[:4], c.cfg["seed_generation"], kit.sha(sdk.SEED),
                       c.review["v7_generation"], c.review["wrapped_generation"])


@pytest.fixture
def scope(cloud, monkeypatch):
    f = SimpleNamespace(c=cloud, now=sdk.now, tick=0, invoked=[], accepted=[], live=True)
    monkeypatch.setattr(snap, "time", SimpleNamespace(time=lambda: f.now, monotonic=lambda: f.tick))
    f.raw, f.binding, f.ticket = once.encode("a" * 64, sdk.now - 60), "b" * 64, "c" * 32
    r = snap.Retirement(f.ticket, kit.sha(f.raw), f.binding, kit.sha(b"retirement"),
                        sdk.now, True, True, True)
    f.receipt = r
    f.expected = _expected(cloud, r)

    def authorize(receipt):
        f.invoked.append(receipt)
        return f.live and receipt == r

    def approve(receipt, handle):
        if f.live and receipt == r and handle == f.expected and not f.accepted:
            f.accepted.append((receipt, handle))
            return True
        return False

    f.authorize, f.approve = authorize, approve
    f.current = lambda receipt, handle: f.live and f.accepted == [(receipt, handle)]
    f.observe = lambda: snap.observe(f.c.provider, f.raw, f.binding, f.ticket, receipt=f.receipt,
                                     authorize=f.authorize, approve=f.approve)
    f.consume = lambda h: snap.consume(h, f.raw, f.binding, f.ticket, receipt=f.receipt,
                                       current=f.current)
    return f


def test_only_the_expected_commitments_cross_the_boundary(scope, api):
    f = scope
    h = f.observe()
    assert type(h) is snap.Handle and h == f.expected
    assert h._fields == ("ticket", "approval_sha256", "binding_sha256", "retirement_sha256",
                         "seed_generation", "seed_sha256", "v7_generation", "wrapped_generation")
    assert f.invoked and set(f.invoked) == {f.receipt}
    assert f.accepted == [(f.receipt, h)]
    assert f.c.reads == [kit.SEED] and not f.c.writes
    assert all(method == "GET" for method, _ in f.c.http)
    assert api.calls == ["pool", "providers", "bucket", "deleted", "history",
                         "state", "shards", "wrapped"] * 2
    assert f.c.provider._phase == "upload" and f.c.provider._packet is None
    pins = f.consume(h)
    assert type(pins) is snap.Pins and pins == h[4:]
    private = (sdk.SEED, kit.BUCKET.encode(), kit.POOL.encode())
    assert not any(k in kit.canonical(h) for k in private)
    assert int(pins.seed_generation) > 2**53
    with pytest.raises(AttributeError):
        h.seed_generation = "3"
    with pytest.raises(AttributeError):
        pins.seed_sha256 = "4" * 64


@pytest.mark.parametrize("delta", [
    {"ticket": "d" * 32}, {"approval_sha256": "3" * 64}, {"binding_sha256": "3" * 64},
    {"record_sha256": "0" * 64}, {"record_sha256": "b" * 64}, {"record_sha256": "A" * 64},
    {"final_saved": False}, {"retired": False}, {"writers_fenced": False},
    {"final_saved": 1}, {"retired": 1}, {"writers_fenced": 1}, {"checked_at": True},
    {"checked_at": float(sdk.now)}, {"checked_at": sdk.now + 1}, {"checked_at": sdk.now - 15},
])
def test_invalid_retirement_before_any_observation(scope, delta):
    f = scope
    f.receipt = f.receipt._replace(**delta)
    with pytest.raises(ValueError, match=STOP):
        f.observe()
    assert not f.invoked and not f.c.http and not f.c.reads and not f.accepted


@pytest.mark.parametrize("case", [
    "missing", "tuple", "ticket", "binding", "approval", "malformed", "future", "too_late",
    "other_record", "no_authority", "no_approval",
])
def test_cannot_derive_authority_from_parameters(scope, case):
    f = scope
    if case == "missing":
        f.receipt = None
    if case == "tuple":
        f.receipt = tuple(f.receipt)
    if case == "ticket":
        f.ticket = "0" * 32
        f.receipt = f.receipt._replace(ticket=f.ticket)
    if case == "binding":
        f.binding = "0" * 64
        f.receipt = f.receipt._replace(binding_sha256=f.binding)
    if case in ("approval", "malformed", "future", "too_late"):
        issued = {"future": sdk.now + 1, "too_late": sdk.now - once.TTL + 3600}.get(case, sdk.now)
        f.raw = once.encode("d" * 64, issued) + (b" " if case == "malformed" else b"")
        if case != "approval":
            f.receipt = f.receipt._replace(approval_sha256=kit.sha(f.raw))
    if case == "other_record":
        f.receipt = f.receipt._replace(record_sha256="d" * 64)
    if case == "no_authority":
        f.authorize = None
    if case == "no_approval":
        f.approve = None
    with pytest.raises(ValueError, match=STOP):
        f.observe()
    assert not f.c.http and not f.c.reads and not f.accepted


@pytest.mark.parametrize("section,change", [
    ("providers", {"nextPageToken": "another"}), ("pool", {"disabled": True}),
    ("bucket", {"projectNumber": "123"}), ("history", {"items": [{}]}),
    ("deleted", {"items": [{}]}), ("history", {"nextPageToken": ""}),
    ("deleted", {"prefixes": ["other"]}), ("state", {"sha256": "3" * 64}),
    ("state", {"generation": True}), ("wrapped", {"generation": "012"}),
    ("shards", {"bucket": "other"}), ("wrapped", {"name": kit.SEED}),
])
def test_fail_before_reading_ciphertext_on_bad_view(scope, api, section, change):
    api.rows[section].update(change)
    with pytest.raises(ValueError, match=STOP):
        scope.observe()
    assert not scope.c.reads and not scope.c.writes and not scope.accepted


@pytest.mark.parametrize("fault", [
    "rule", "pool", "history", "deleted", "shards", "wrapped", "state", "extra", "expired",
    "monotonic", "backdated", "withdrawn",
])
def test_both_sides_of_the_single_read_must_agree(scope, api, monkeypatch, fault):
    f = scope
    read = f.c.provider._read

    def changed(*args):
        data = read(*args)
        if fault == "rule":
            f.c.old["attributeCondition"] = kit.condition(f.c.cfg["digest"])
        if fault == "pool":
            api.rows["pool"]["disabled"] = False  # valid, but not the identical observation
        if fault in ("history", "deleted"):
            api.rows[fault]["items"] = [{"name": kit.OBJECT, "generation": "12"}]
        if fault in ("shards", "wrapped", "state"):
            api.rows[fault]["generation"] = "4321"
        if fault == "extra":
            api.rows["wrapped"]["unexpected"] = "never export"
        if fault == "expired":
            f.now, f.tick = sdk.now + 15, 15
        if fault == "monotonic":
            f.tick = 3
        if fault == "backdated":
            f.now -= 1
        if fault == "withdrawn":
            f.live = False
        return data

    monkeypatch.setattr(f.c.provider, "_read", changed)
    with pytest.raises(ValueError, match=STOP):
        f.observe()
    assert f.c.reads == [kit.SEED] and not f.c.writes and not f.accepted
    if fault == "withdrawn":
        assert len(f.c.http) == 8


@pytest.mark.parametrize("fault", [
    "wrong_rule", "wrong_bytes", "retired", "empty", "large", "lost",
])
def test_no_unconfirmed_seed_or_provider_diagnostics(scope, monkeypatch, capsys, fault):
    f = scope
    if fault == "wrong_rule":
        f.c.old["attributeCondition"] = kit.condition(f.c.cfg["digest"])
    if fault == "wrong_bytes":
        f.c.faults[kit.SEED] = bytes(len(sdk.SEED))
    if fault == "retired":
        f.c.faults["retired"] = kit.SEED
    if fault in ("empty", "large"):
        f.c.faults["meta"] = {"size": 0 if fault == "empty" else 64 * 1024 * 1024 + 1}
    if fault == "lost":
        def lost(*args):
            raise TimeoutError(sdk.SEED)
        monkeypatch.setattr(f.c.provider, "_read", lost)
    with pytest.raises(ValueError, match=STOP) as caught:
        f.observe()
    assert not f.accepted and not f.c.writes
    assert caught.value.__context__ is None and sdk.SEED.decode() not in str(caught.value)
    assert capsys.readouterr() == ("", "")
    if fault in ("wrong_rule", "empty", "large"):
        assert not f.c.reads


@pytest.mark.parametrize("step", ["authorize", "approve"])
@pytest.mark.parametrize("fault", ["late", "lost", "revoked"])
def test_no_export_if_authority_changes_during_a_check(scope, step, fault):
    f = scope
    original = getattr(f, step)

    def change(*args):
        result = original(*args)
        if fault == "late":
            f.now += 15
            f.tick += 15
        if fault == "lost":
            raise TimeoutError("unconfirmed")
        if fault == "revoked":
            f.live = False
        return result

    setattr(f, step, change)
    with pytest.raises(ValueError, match=STOP):
        f.observe()
    if step == "authorize":
        # A positive check may become stale after returning: no subsequent
        # protected call is possible after the next local veto.
        assert len(f.c.http) <= 1 and not f.c.reads and not f.accepted
    assert not f.c.writes


@pytest.mark.parametrize("step", ["authorize", "approve", "current"])
@pytest.mark.parametrize("result", [1, "true", None, False])
def test_literal_affirmative_only(scope, step, result):
    f = scope
    setattr(f, step, lambda *args: result)
    with pytest.raises(ValueError, match=STOP):
        f.consume(f.observe())
    if step == "authorize":
        assert not f.c.http
    assert not f.c.writes


@pytest.mark.parametrize("field,value", [
    ("ticket", "f" * 32), ("approval_sha256", "1" * 64), ("binding_sha256", "a" * 64),
    ("retirement_sha256", "f" * 64), ("seed_generation", "001"), ("seed_sha256", "0" * 64),
    ("v7_generation", 1), ("wrapped_generation", "9223372036854775808"),
])
def test_consumer_rejects_bad_scope_even_before_authority(scope, field, value):
    f = scope
    h = f.observe()._replace(**{field: value})
    f.current = lambda *_: pytest.fail("malformed handle reached verifier")
    with pytest.raises(ValueError, match=STOP):
        f.consume(h)


@pytest.mark.parametrize("fault", [
    "seed_generation", "seed_sha256", "v7_generation", "wrapped_generation", "other_record",
    "rebrand", "raw_tuple", "withdrawal", "timeout", "late_authorization",
])
def test_consumer_requires_original_authenticated_pair_and_live_reservation(scope, fault):
    f = scope
    h = f.observe()
    calls = list(f.c.http)
    if fault in snap.Pins._fields:
        h = h._replace(**{fault: "3" * 64 if fault == "seed_sha256" else "342"})
    if fault == "other_record":
        f.receipt = f.receipt._replace(record_sha256="f" * 64)
        h = h._replace(retirement_sha256=f.receipt.record_sha256)
    if fault == "rebrand":
        f.now += 15
        f.receipt = f.receipt._replace(checked_at=f.now)
    if fault == "raw_tuple":
        h = tuple(h)
    if fault == "withdrawal":
        f.live = False
    if fault == "timeout":
        f.now += 15
    if fault == "late_authorization":
        def late(*args):
            f.now += 15
            f.tick += 15
            return True
        f.current = late
    with pytest.raises(ValueError, match=STOP):
        f.consume(h)
    assert f.c.http == calls and f.c.reads == [kit.SEED] and not f.c.writes


def test_synthetic_cutover_uses_only_verified_pins(switch, cloud, monkeypatch):  # noqa: F811
    f, c = switch, cloud
    monkeypatch.setattr(snap, "time", f.watcher.time)
    s = f.store
    insert(s, "waiting")
    retired, frozen, review = f.change.retired, f.change.frozen_plan, f.change.review
    approved = []

    def observe(raw, binding, ticket):
        assert retired(raw, binding, ticket) and not c.reads
        r = snap.Retirement(ticket, kit.sha(raw), binding, kit.sha(b"retirement"),
                            f.now, True, True, True)
        expected = _expected(c, r)
        h = snap.observe(c.provider, raw, binding, ticket, receipt=r,
                         authorize=lambda x: x == r and f.lease,
                         approve=lambda x, y: (x, y) == (r, expected) and f.lease)
        approved.append((r, h))
        return True

    def consume(raw, binding, ticket):
        (r, h), = approved
        return snap.consume(h, raw, binding, ticket, receipt=r,
                            current=lambda x, y: approved == [(x, y)] and f.lease)

    def plan(raw, binding, ticket):
        frozen(raw, binding, ticket)
        pins = consume(raw, binding, ticket)
        f.config.update(seed_generation=pins.seed_generation, seed_sha256=pins.seed_sha256)
        return pool.canonical(f.config)

    def packet(raw, binding, ticket, proof):
        records, zones = review(raw, binding, ticket, proof)
        pins = consume(raw, binding, ticket)
        retirement = json.loads(records["retirement.json"])
        assert retirement["record_sha256"] == approved[0][1].retirement_sha256
        doc = json.loads(records["review.json"])
        doc.update(v7_generation=pins.v7_generation, wrapped_generation=pins.wrapped_generation)
        records["review.json"] = kit.canonical(doc)
        return records, zones

    f.change.retired, f.change.frozen_plan, f.change.review = observe, plan, packet
    ticket = f.start()
    assert not c.http
    f.finish(ticket)
    assert f.handoff.status(s, f.r) == "completed" and not cut.is_held(s, e.NODE)
    assert s.q("SELECT status FROM submissions WHERE id='waiting'") == [("queued",)]
    assert c.reads == [kit.SEED] and not c.writes and len(approved) == 1
