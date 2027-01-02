"""Pre-dispatch delivery check on existing Enable traffic, never a job.

The provider-pinned manifest commits to an independent recipient through
five fresh boot labels. Metadata alone never chooses the recipient. The
Hub transports ciphertext; the reviewer must verify Google evidence.
"""
import base64
import hashlib
import json
import re
import time

from . import enable_once, enable_pool_config as plans, enable_shared as e, enable_tee

CHECK = "X-BMB-Enable-Check"
_HUB = "https://eval.biomodelbench.org"
PREFIX = "X-BMB-Enable-Reply-"
_CHUNK = 3072
_PARTS = 6
MAX_ROUNDS = 17  # initial observation, at most 4 locks + 12 active uploads


def _require(ok):
    if not ok:
        raise ValueError("Enable delivery unconfirmed. Do not release work.")


def _hex(s, length=64):
    return type(s) is str and len(s) == length and s != "0"*length and re.fullmatch("[0-9a-f]+", s)


def boots(ticket, public):
    """Public, generation-specific recipient commitments. Not authentication."""
    _require(_hex(ticket, 32) and _hex(public))
    labels = [hashlib.sha256(
        f"enable-recipient/v1:{ticket}:{public}:{i}".encode("ascii")
    ).hexdigest()[:32] for i in range(5)]
    _require(len({ticket, "0"*32, *labels}) == 7)
    return labels


def parse(value):
    _require(type(value) is str and len(value) <= 210)
    phase, public, wave, nonce = value.split(".")
    _require(phase in ("align", "prove") and all(_hex(v) for v in (public, wave, nonce))
             and len({public, wave, nonce}) == 3)
    return phase, public, wave, nonce


def binding(config, lane, check, poll, busy, following):
    """Bind the worker's exact prior response and the next request together."""
    _require(parse(check)[0] == "prove" and type(lane) is int and 0 <= lane < 5)
    _require(_hex(poll, 32) and _hex(following, 32) and poll != following
             and type(busy) is str and busy in ("0", "1"))
    data = dict(schema="enable-delivered/v1", check=check,
                config=hashlib.sha256(plans.canonical(config).encode("ascii")).hexdigest(),
                lane=lane, boot=config["boots"][lane], poll=poll, busy=busy, following=following,
                contract=enable_once.CONTRACT, ready=True, empty=True, gpu_checked=True)
    raw = json.dumps(data, sort_keys=True, separators=(",", ":")).encode("ascii")
    return hashlib.sha256(raw).hexdigest()


def parts(ciphertext):
    # The sealed box adds 48 bytes to the poll (32), busy (1) and statement.
    _require(type(ciphertext) is bytes and 81 < len(ciphertext) <= 12288 + 81)
    raw = base64.urlsafe_b64encode(ciphertext).decode("ascii")
    return {PREFIX + str(i // _CHUNK): raw[i:i + _CHUNK] for i in range(0, len(raw), _CHUNK)}


def envelope(headers):
    """Only one bounded, canonical encoding, even with duplicate HTTP fields."""
    names = [k for k in headers.keys() if k.lower().startswith(PREFIX.lower())]
    if not names:
        return None
    _require(len(names) <= _PARTS)
    fragments = {}
    for i in range(len(names)):
        name = PREFIX + str(i)
        (value,) = headers.get_all(name) or ()
        _require(type(value) is str and 0 < len(value) <= _CHUNK)
        fragments[name] = value
    data = base64.b64decode("".join(fragments.values()), altchars=b"-_", validate=True)
    _require(parts(data) == fragments)
    return data


class Delivery:
    """Only used after the production self-test and ledger open.

    No secret, service credential, submission, result or raw statement in
    a header. Any handout or failed attempt retires this observer.
    """

    def __init__(self, lane):
        self._lane = lane
        self._start = time.monotonic()
        self._wave = self._pending = None
        self._used = set()
        self._closed = False

    def retire(self):
        self._closed = True
        self._pending = None

    def _ready(self):
        lane = self._lane
        w = lane.worker
        api = lane.api
        _require(not self._closed and 0 <= time.monotonic() - self._start < 1200
                 and api.url == _HUB
                 and api.config["slots"] == 5 and "parent_sha256" not in api.config
                 and api.scorer_generation == api.config["generation"]
                 and api.boot == api.config["boots"][api.lane]
                 and lane.job is None and lane.waiting is None and not lane.stop
                 and not w._jobs and not w._assembled and not w._blocked and not w.status
                 and not w._validation_gpu_lost
                 and w.cfg.validation_gpu_checked
                 and w.cfg.validation_gpu_checked == e.validation_gpu_key(w.cfg)
                 and lane.ledger.bound_to(api.config, api.lane, api.boot) is True)
        raw = json.dumps(w.cfg.tasks[e.TASK].contract.public(), sort_keys=True,
                         separators=(",", ":"), allow_nan=False).encode()
        _require(hashlib.sha256(raw).hexdigest() == enable_once.CONTRACT)

    def received(self, headers, poll, busy):
        values = headers.get_all(CHECK)
        if not values or self._closed:
            return
        try:
            (check,) = values
            phase, public, wave, nonce = parse(check)
            api = self._lane.api
            _require(boots(api.scorer_generation, public) == api.config["boots"]
                     and nonce not in self._used and self._pending is None
                     and len(self._used) <= MAX_ROUNDS and _hex(poll, 32)
                     and type(busy) is str and busy in ("0", "1"))
            self._ready()
            self._used.add(nonce)
            if phase == "align":
                # Advance a single idle HELLO. Never suppress or postpone
                # an inventory or poll for work early.
                _require(self._wave is None)
                self._wave = wave
                self._lane.next_hello = 0
            else:
                _require(self._wave == wave)
                self._pending = check, poll, busy, time.monotonic()
        except Exception:
            # Only the switch fails. The independent receiver cannot
            # proceed without this exact answer.
            self.retire()

    def outgoing(self, following):
        if self._pending is None:
            return {}
        check, poll, busy, received = self._pending
        self._pending = None  # once only, even on ambiguous transport
        try:
            from nacl.public import PublicKey, SealedBox

            _, public, _, nonce = parse(check)
            self._ready()
            api = self._lane.api
            digest = binding(api.config, api.lane, check, poll, busy, following)
            # Recheck just before asking for evidence, not while reading a
            # response. Only this normal pre-assignment poll does extra I/O.
            lane, w = self._lane, self._lane.worker
            _require(0 <= time.monotonic() - received < 20
                     and lane.ledger.held() == [] and lane.verify_policy() is True
                     and w.accepting() is True and w.why_not() is None
                     and w._validation_gpu_ready() is True)
            self._ready()
            _require(0 <= time.monotonic() - received < 20)
            token = enable_tee.statement(nonce, digest)
            _require(type(token) is bytes and 0 < len(token) <= 12288)
            sealed = SealedBox(PublicKey(bytes.fromhex(public))).encrypt(
                (poll + busy).encode("ascii") + token)
            _require(0 <= time.monotonic() - received < 24)
            return parts(sealed)
        except Exception:
            self.retire()
            return {}
