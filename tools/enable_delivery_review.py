"""One explicitly enrolled Enable delivery verifier for a staffed Hub.

NO approval, listener, scheduler or production release. The independent
operator supplies a local veto and a currently trusted Google key set. This
verifier is intentionally unable to use the pre-delivery image. A witness
cannot replace the original operator authority, consent or placement receipt.
"""
import os
import secrets
import threading

from bmb_eval import enable_delivery as wire, enable_once
from tools import enable_device_proof as proof, enable_handoff as handoff, enable_intake as intake

_PRE_DELIVERY = (
    "ad0b6ae7c88a56b55a466f44d3130f17354aa13e",
    "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc",
    "bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492",
)


def _check(ok):
    if not ok:
        raise ValueError("Enable delivery review incomplete. Keep assignments held.")


class _Round:
    """Only bounded public challenges and opaque encrypted replies in HTTP threads."""

    def __init__(self, phase, checks, until):
        self.phase = phase
        self.checks = checks
        self.until = until
        self.sent = {}
        self.replies = {}

    def offer(self, route, now):
        _check(now < self.until)
        if route.lane not in self.sent:
            self.sent[route.lane] = (route.poll, now)
            return self.checks[route.lane]

    def settle(self, route, headers):
        sealed = wire.envelope(headers)
        i = route.lane
        if self.phase == "align":
            _check(sealed is None)
            if route.poll is None and i in self.sent:
                self.replies[i] = True
        elif i in self.sent and route.poll != self.sent[i][0] and i not in self.replies:
            _check(route.poll is not None and sealed is not None)
            self.replies[i] = route.poll, sealed
        else:
            _check(sealed is None)

    def complete(self):
        return len(self.sent) == len(self.replies) == 5


class Reviewer:
    """Create once before standby; bind .boots(ticket) in the reviewed plan.

    Pass the instance itself as read_wave. current() must be a separately
    maintained, nonblocking local veto (including key freshness). Never
    expose the private key, envelopes, device IDs, or raw statements.
    """

    def __init__(self, *, keys, current):
        from nacl.public import PrivateKey, SealedBox

        self._owner = os.getpid(), threading.get_ident()
        self._release = handoff.SOURCE, handoff.DIGEST, handoff.PROOF
        _check(all(a != b for a, b in zip(self._release, _PRE_DELIVERY, strict=True)))
        _check(type(keys) is dict and keys and callable(current))
        self._keys, self._current = dict(keys), current
        self._ticket = self._scope = self._devices = None
        self._rounds = 0
        self._used = set()
        key = PrivateKey.generate()
        self._public = bytes(key.public_key).hex()
        self._opener = SealedBox(key)
        _check(self.live())

    def close(self):
        self._opener = self._devices = None
        self._keys.clear()

    def live(self):
        try:
            _check(self._owner == (os.getpid(), threading.get_ident())
                   and self._release == (handoff.SOURCE, handoff.DIGEST, handoff.PROOF)
                   and self._opener is not None and self._current() is True)
            return True
        except Exception:
            self.close()
            return False

    def boots(self, ticket):
        _check(self.live() and self._ticket in (None, ticket))
        labels = wire.boots(ticket, self._public)
        self._ticket = ticket
        return labels

    def confirm(self, ticket, config):
        _check(self.live() and ticket == self._ticket and config["generation"] == ticket
               and config["boots"] == self.boots(ticket)
               and config["slots"] == 5 and "parent_sha256" not in config
               and (config["source"], config["digest"]) == self._release[:2])

    def _turn(self, phase, budget):
        _check(self._valid())
        checks = []
        for _ in range(5):
            nonce = secrets.token_hex(32)
            _check(nonce not in self._used)
            self._used.add(nonce)
            check = ".".join((phase, self._public, self._wave, nonce))
            wire.parse(check)
            checks.append(check)
        until = min(self._scope.ready_by, intake.time.time() + budget)
        turn = _Round(phase, tuple(checks), until)
        self._observer.exchange(self._scope, self._fence, self._valid, turn, until)
        _check(self._valid())
        return turn

    def _valid(self):
        return self.live() and self._reserved(self._scope, self._fence) is True

    def bind(self, observer, scope, fence, identities, reserved):
        """After five independent placement checks and initial normal polls."""
        try:
            _check(self.live() and self._scope is None and type(observer) is intake.Observation)
            self._plan = handoff._validate(scope.request)
            self.confirm(scope.request.ticket, self._plan)
            self._observer, self._scope, self._fence = observer, scope, fence
            self._identities, self._reserved = identities, reserved
            self._wave = intake.wave_id(scope, fence)
            # One early HELLO aligns staggered workers. The observer then
            # requires two new natural GETs following EACH fresh inventory.
            self._turn("align", 40)
        except BaseException:
            self.close()
            raise

    def _read(self):
        _check(self._scope is not None and self._rounds < wire.MAX_ROUNDS and self._valid())
        self._rounds += 1
        turn = self._turn("prove", 26)
        rows, devices = [], []
        for i, (boot, instance, operation) in enumerate(self._identities):
            _check(self._valid())
            check = turn.checks[i]
            challenged, sent_at = turn.sent[i]
            following, sealed = turn.replies[i]
            body = self._opener.decrypt(sealed)
            poll, busy = body[:32].decode("ascii"), body[32:33].decode("ascii")
            _check(poll == challenged)
            zone = self._scope.request.zones[i]
            devices.append(proof.verify(
                body[33:], challenge=wire.parse(check)[-1],
                binding=wire.binding(self._plan, i, check, poll, busy, following),
                instance=instance, name=f"bmb-enable-v7-{self._ticket}-{i}", zone=zone,
                digest=handoff.DIGEST, manifest=self._scope.request.manifest_sha256,
                issued_after=sent_at, now=intake.time.time(), keys=self._keys))
            rows.append(intake.Worker(
                i, boot, zone, instance, operation, handoff.DIGEST, enable_once.CONTRACT,
                poll, busy, True, True, True, True))
        _check(len(set(devices)) == 5 and self._devices in (None, tuple(devices)))
        self._devices = tuple(devices)
        now = intake.time.time()
        # Issuance is integral seconds. Never refresh a worker's safety
        # window merely because the last response took longer to arrive.
        until = min(self._scope.ready_by, min(int(t) + 30 for _, t in turn.sent.values()))
        _check(self._valid() and now < min(until, turn.until))
        return intake.Wave(self._wave, now, until, tuple(rows))

    def __call__(self):
        try:
            return self._read()
        except Exception:
            self.close()
        _check(False)
