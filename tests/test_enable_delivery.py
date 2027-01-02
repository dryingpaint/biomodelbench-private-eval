"""Exercise the actual worker request builder. No live socket or production claim."""
from contextlib import nullcontext
from email.message import Message
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

from bmb_eval import enable_delivery as d, enable_pool as worker, enable_shared as e, node
from test_enable_pool import plan

with pytest.MonkeyPatch.context() as p:
    p.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_delivery_review as review

box = pytest.importorskip("nacl.public")
WAVE = "1"*64
ALIGN = "2"*64
PROVE = "3"*64
POLL = "e"*32
FOLLOWING = "d"*32


def _headers(fields):
    h = Message()
    for name, value in fields.items():
        h[name] = value
    return h


def _check(phase, public, nonce, *, wave=WAVE):
    return ".".join([phase, public, wave, nonce])


@pytest.fixture
def harness(monkeypatch):
    secret = box.PrivateKey.generate()
    public = bytes(secret.public_key).hex()
    cfg = plan()
    cfg["boots"] = d.boots(cfg["generation"], public)
    t = NS(now=1, calls=[], messages=[], reply=None, body=b"fictive")
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    monkeypatch.setattr(d, "time", NS(monotonic=lambda: t.now))
    monkeypatch.setattr(e, "validation_gpu_key", lambda c: "successful-self-test")
    monkeypatch.setattr(d.enable_once, "CONTRACT", worker._sha({"v7": True}))
    api = worker.Client(d._HUB, "not-a-credential", cfg, 0)
    contract = NS(public=lambda: {"v7": True})
    compute = NS(api=api, accepting=lambda: True, _blocked={}, _assembled={}, _jobs={}, status={},
                 _validation_gpu_lost=False, _validation_gpu_ready=lambda: True, why_not=lambda: None,
                 cfg=NS(validation_gpu_checked="successful-self-test", tasks={e.TASK: NS(
                     contract=contract)}, batch_families=False), _sealed_enable=lambda: True,
                 parallel=1)
    lane = worker.Lane(compute, NS(bound_to=lambda *a: True, held=lambda: []), lambda: True)
    lane.next_hello = 60

    def statement(nonce, digest):
        t.calls.append((nonce, digest))
        return t.body

    def send(req, **kw):
        assert req.full_url == d._HUB + "/v1/node/next" and req.get_method() == "GET"
        t.messages.append(_headers(req.headers))
        if t.reply == "lost":
            raise OSError
        return nullcontext(t.reply)

    def empty(poll, check=None, busy="1"):
        t.reply = NS(status=204, headers=_headers({"X-BMB-Enable-Busy": busy}))
        if check is not None:
            t.reply.headers[d.CHECK] = check
        api.poll = poll
        assert api.next() is None and api.poll is None and api.busy is (busy == "1")

    monkeypatch.setattr(api, "_open", send)
    monkeypatch.setattr(d.enable_tee, "statement", statement)
    t.lane, t.api, t.cfg, t.public, t.secret = lane, api, cfg, public, secret
    t.empty, t.align, t.check = empty, _check("align", public, ALIGN), _check("prove", public, PROVE)
    return t


@pytest.mark.parametrize("busy", ["0", "1"])
@pytest.mark.parametrize("size", [1, 2048, 4096, 12288])
def test_prior_reply_once_in_next_request(harness, busy, size):
    f = harness
    f.body = b"x"*size
    f.empty("a"*31 + "b", f.align)
    assert f.lane.next_hello == 0
    f.empty(POLL, f.check, busy)
    assert f.calls == [] and not any(d.envelope(headers) for headers in f.messages)
    f.empty(FOLLOWING, busy="0" if busy == "1" else "1")
    blob = d.envelope(f.messages[-1])
    assert box.SealedBox(f.secret).decrypt(blob) == (POLL + busy).encode() + f.body
    assert f.calls == [(PROVE, d.binding(f.cfg, 0, f.check, POLL, busy, FOLLOWING))]
    f.empty("8"*32)
    assert len(f.calls) == 1 and d.envelope(f.messages[-1]) is None


@pytest.mark.parametrize("fault", [
    "wrong-recipient", "different-wave", "repeat", "held", "busy", "job", "waiting", "status",
    "boot", "expired", "policy", "gpu", "self-test", "bad-contract", "different-hub",
    "unbound", "scope", "invalid-check", "clock", "conflict", "slot", "late",
])
def test_no_statement_on_missing_or_conflicting_evidence(harness, fault):
    f = harness
    a, w, lane = f.api, f.lane.worker, f.lane
    f.empty("b"*32, f.align)
    if fault == "different-wave":
        f.check = _check("prove", f.public, PROVE, wave="7"*64)
    elif fault == "repeat":
        f.check = _check("prove", f.public, ALIGN)
    elif fault == "wrong-recipient":
        f.check = _check("prove", "7"*64, PROVE)
    elif fault == "scope":
        a.config["parent_sha256"] = "6"*64
    elif fault == "invalid-check":
        f.check += ".extra"
    elif fault == "slot":
        a.config["slots"] = 1
    f.empty(POLL, f.check)
    if fault == "held":
        lane.ledger.held = lambda: ["existing"]
    elif fault == "busy":
        w._jobs["active"] = True
    elif fault == "job":
        lane.job = {}
    elif fault == "waiting":
        lane.waiting = {}
    elif fault == "status":
        w.status["unready"] = True
    elif fault == "boot":
        a.boot = "3"*32
    elif fault == "expired":
        f.now += 1200
    elif fault == "clock":
        f.now -= 1
    elif fault == "policy":
        lane.verify_policy = lambda: False
    elif fault == "gpu":
        w._validation_gpu_ready = lambda: False
    elif fault == "self-test":
        w.cfg.validation_gpu_checked = None
    elif fault == "bad-contract":
        w.cfg.tasks[e.TASK].contract.public = lambda: {}
    elif fault == "unbound":
        lane.ledger.bound_to = lambda *a: False
    elif fault == "conflict":
        worker.Lane(w, lane.ledger, lambda: True)
    elif fault == "late":
        f.now += 20
    elif fault == "different-hub":
        a.url = "https://other.invalid"
    assert not a._delivery.outgoing(FOLLOWING) and not f.calls
    assert not a._delivery.outgoing("9"*32)


@pytest.mark.parametrize("index", range(3))
def test_old_image_never_arms_or_issues_challenge(index, monkeypatch):
    for i, attr in enumerate(("SOURCE", "DIGEST", "PROOF")):
        monkeypatch.setattr(review.handoff, attr, review._PRE_DELIVERY[i] if i == index else "fresh")
    with pytest.raises(ValueError):
        review.Reviewer(keys={"fake": object()}, current=lambda: True)


@pytest.mark.parametrize("case", [
    "repeat", "extra", "wrong-name", "missing", "whitespace", "excess", "short", "not-canonical"
])
def test_only_one_bounded_ciphertext_can_be_present(case):
    parts = d.parts(b"X"*8193)
    name = d.PREFIX + "1"
    if case == "repeat":
        parts[name.lower()] = parts[name]
    elif case == "extra":
        parts[d.PREFIX+"7"] = "FFFF"
    elif case == "wrong-name":
        parts[d.PREFIX+"01"] = parts.pop(name)
    elif case == "missing":
        del parts[name]
    elif case == "whitespace":
        parts[name] = parts[name].replace("W", " ")
    elif case == "short":
        parts[name] = ""
    elif case == "excess":
        parts[name] += "ABCD"
    elif case == "not-canonical":
        parts[d.PREFIX+"3"] += "="
    with pytest.raises(ValueError):
        d.envelope(_headers(parts))


def test_replayed_nonce_never_reissues(harness):
    f = harness
    f.empty("1"*32, f.align)
    f.empty(POLL, f.check)
    f.empty(FOLLOWING, f.check)
    assert d.envelope(f.messages[-1]) is not None
    f.empty("9"*32)
    assert len(f.calls) == 1 and not d.envelope(f.messages[-1])


def test_failed_recipient_never_reenabled(harness, monkeypatch):
    f = harness
    calls = []
    monkeypatch.setattr(review, "_PRE_DELIVERY", ("retired",)*3)
    reviewer = review.Reviewer(keys={"synthetic": object()}, current=lambda: not calls)
    assert reviewer.live()
    calls.append(True)
    assert not reviewer.live()
    calls.clear()
    assert not reviewer.live()
    with pytest.raises(ValueError):
        reviewer.boots(f.cfg["generation"])


def test_handout_retires_proof_without_affecting_jobs(harness):
    f = harness
    f.empty("b"*32, f.align)
    f.reply = NS(status=200, read=lambda n: b'{"submission_id":"ordinary"}')
    assert f.api.next() == {"submission_id": "ordinary"}
    f.empty(POLL, f.check)
    f.empty(FOLLOWING)
    assert not f.calls


def test_lost_response_never_issues_duplicate(harness):
    f = harness
    f.empty("b"*32, f.align)
    f.empty(POLL, f.check)
    f.api.poll = FOLLOWING
    f.reply = "lost"
    with pytest.raises(node.HubError):
        f.api.next()
    assert f.api.poll == FOLLOWING and len(f.calls) == 1 and d.envelope(f.messages[-1])

    f.empty(FOLLOWING)
    assert len(f.calls) == 1 and d.envelope(f.messages[-1]) is None
