"""A single approved Cloud Run execution in Enable's project.

The foreground program and user credentials are never used.
"""
from contextlib import chdir
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from urllib.parse import urlsplit

from . import approve as kit, cloud_observe, invocation, once, request, start

_STOP = "Enable handoff unconfirmed. Keep records and holds; reconcile, do not retry."
_STORAGE = "https://storage.googleapis.com"
_STARTUP = 300


def invite_until(policy):
    """Last advertised launch second, leaving room to actually start the job."""
    return policy["expires_at"] - invocation.TTL - _STARTUP


def _require(ok):
    kit.require(ok, _STOP)


def _doc(raw):
    value = json.loads(raw.decode("ascii"), object_pairs_hook=kit.unique)
    _require(type(value) is dict and kit.canonical(value) == raw)
    return value


def _hash(value):
    return kit.matches(value, r"[0-9a-f]{64}") and value != "0" * 64


def _prepared(policy, ready, now):
    """Bind preflight approval to the exact, independently registered release."""
    p, r = _doc(policy), _doc(ready)
    _require(_hash(r["clearance_sha256"]) and type(r["checked_at"]) is int
             and p["not_before"] <= r["checked_at"] <= now < p["expires_at"]
             and ready == kit.canonical(dict(
                 schema="enable-job-ready/v1", policy_sha256=kit.sha(policy),
                 project=kit.PROJECT, job=invocation.JOB, from_digest=kit.OLD,
                 digest=request.DIGEST, source=request.SOURCE, proof=request.PROOF,
                 package=kit.V7, slots=5, clearance_sha256=r["clearance_sha256"],
                 checked_at=r["checked_at"], expires_at=p["expires_at"])))
    return p


def _active(mail):
    _require(mail.read("reviewer/withdrawn.json", optional=True) is None)


def invitation(mail, job, *, now):
    """For the independent reviewer, only after preflight and a fresh Google GET."""
    policy = mail.read("reviewer/policy.json")
    ready = mail.read("reviewer/ready.json")
    p = _prepared(policy, ready, now)
    _require(now + 3600 <= invite_until(p))
    for name in ("owner/approval.json", "owner/bound.json", "owner/created.json",
                 "owner/started.json", "owner/completion.json", "bmb/lease.json",
                 "bmb/ack.json", "reviewer/lease.json", *("bmb/" + k for k in start.DATA)):
        _require(mail.read(name, optional=True) is None)
    _active(mail)
    return invocation.command(p, job, now=now)


class _Clock:
    """One monotonic clock across the full wait; never create a new window."""

    def __init__(self):
        self.wall, self.tick = time.time(), time.monotonic()
        self.previous, self.elapsed = self.wall, 0

    def now(self):
        now, elapsed = time.time(), time.monotonic() - self.tick
        _require(now >= self.previous and self.elapsed <= elapsed
                 and abs(now - self.wall - elapsed) < 3)
        self.previous, self.elapsed = now, elapsed
        return int(max(now, self.wall + elapsed))


def _records(mail, review_hash, seed_hash, clock):
    # One task owns this process. No code is downloaded or loaded from the packet.
    # Use the pinned reviewer; copies persist only for local verification.
    with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
        for name, limit in start.DATA.items():
            raw = mail.read("bmb/" + name)
            _require(0 < len(raw) <= limit)
            start.save(Path.cwd() / name, raw)
        manifest, cfg = kit.inspect_manifest(kit.FILE)
        _require(cfg["slots"] == 5 and cfg["seed_sha256"] == seed_hash
                 and cfg["source"] == request.SOURCE and cfg["digest"] == request.DIGEST
                 and cfg["generation"] not in cfg["boots"]
                 and "0" * 32 not in [cfg["generation"], *cfg["boots"]])
        review = kit.check_review(manifest, cfg, review_hash, clock.now())
        _require(review["provenance_sha256"] == request.PROOF)
        return manifest, cfg, review


def _execute(mail, provider):
    clock = _Clock()
    policy = mail.read("reviewer/policy.json")
    ready = mail.read("reviewer/ready.json")
    private = _prepared(policy, ready, clock.now())
    # Wait only for positive startup lag of this one confirmed, immutable
    # execution. An ambiguous read or a new execution never starts the drain.
    started, live = provider.observe_start(private)
    for _ in range(30):
        if live is True:
            break
        _active(mail)
        _require(live is False and clock.now() < min(clock.wall + 60, started.issued_at + _STARTUP))
        time.sleep(2)
        seen, live = provider.observe_start(private)
        _require(seen == started)
    _require(live is True and clock.now() < clock.wall + 65)
    _require(type(started) is invocation.Invocation
             and _doc(ready)["checked_at"] <= started.issued_at <= clock.now() < started.issued_at + _STARTUP)
    decision = once.encode(started.binding_sha256, started.issued_at)
    expires = once.parse(decision)["expires_at"]
    decision_id = kit.sha(decision)

    def current():
        _require(clock.now() < expires and provider.invocation(private) == started
                 and policy == mail.read("reviewer/policy.json")
                 and ready == mail.read("reviewer/ready.json"))
        _active(mail)
        _require(clock.now() < expires)

    current()
    _require(cloud_observe.initial(provider.get) is True)
    current()
    _require(clock.now() < started.issued_at + _STARTUP)
    _require(mail.create("owner/approval.json", decision) is True)
    while True:
        _active(mail)
        _require(clock.now() < expires - 3600)
        initial = mail.read("bmb/lease.json", optional=True)
        if initial is not None:
            break
        time.sleep(4)
    witness = _doc(mail.read("reviewer/lease.json"))
    ticket, review_hash, seed_hash = (witness[k] for k in (
        "generation", "review_sha256", "seed_sha256"))
    _require(_hash(seed_hash) and _hash(review_hash) and seed_hash != review_hash)
    manifest, cfg, review = _records(mail, review_hash, seed_hash, clock)
    until = review["expires_at"]
    issued = review["issued_at"]
    _require(started.issued_at <= issued <= clock.now() < until <= expires
             and cfg["generation"] == ticket and _doc(initial)["generation"] == ticket)
    params = dict(generation=ticket, review_sha256=review_hash, expires_at=until)
    exact = dict(params, approval_sha256=decision_id, seed_sha256=seed_hash)
    deadline = min(issued + 900, until)
    stamps = {}

    def pulse(name, raw, schema, fields):
        stamp = _doc(raw)["checked_at"]
        now = clock.now()
        _require(type(stamp) is int and issued <= stamp <= now < stamp + 15
                 and raw == kit.canonical(dict(fields, schema=schema, checked_at=stamp)))
        if name in stamps:
            _require(stamps[name] <= stamp and now < stamps[name] + 15)
        stamps[name] = stamp

    def both(first=None):
        a, b = first if first else (mail.read("bmb/lease.json"), mail.read("reviewer/lease.json"))
        pulse("operator", a, "enable-owner-window/v1", params)
        pulse("independent", b, "enable-independent-window/v1", exact)
        _active(mail)
        _require(clock.now() < min(stamps.values()) + 15)

    def guard(margin=0):
        current()
        _require(mail.read("owner/approval.json") == decision)
        both()
        _require(clock.now() < deadline - margin)

    both((initial, kit.canonical(witness)))
    guard(180)
    binding = kit.canonical(dict(schema="enable-owner-bound/v1", **exact,
                                 hub_fingerprint=review["hub_fingerprint"],
                                 manifest_sha256=kit.sha(manifest)))
    _require(mail.create("owner/bound.json", binding) is True)
    before = provider.inspect(cfg, manifest, review, None, "upload")

    def creating():
        _require(mail.read("owner/bound.json") == binding)
        guard(120)
        return True

    gen = provider.create(manifest, review, before, creating)
    _require(kit.generation(gen))
    created = kit.canonical(dict(object_generation=gen, binding_sha256=kit.sha(binding)))
    _require(mail.create("owner/created.json", created) is True)
    time.sleep(1.01)  # Require a current observation, not a rounded future creation.
    guard(60)
    same = provider.inspect(cfg, manifest, review, gen, "condition")
    _require(kit.canonical(same) == kit.canonical(before))
    marker = kit.canonical(dict(created_sha256=kit.sha(created), approval_sha256=decision_id))
    _require(mail.create("owner/started.json", marker) is True)

    def changing():
        _require(mail.read("owner/bound.json") == binding
                 and mail.read("owner/created.json") == created
                 and mail.read("owner/started.json") == marker)
        guard(60)
        return True

    _require(provider.replace(same, changing) is True)
    after = provider.inspect(cfg, manifest, review, gen, "verify")
    _require(len(before) == 1 and before[0]["attributeCondition"] == kit.condition(kit.OLD)
             and kit.canonical(after) == kit.canonical([
                 dict(before[0], attributeCondition=kit.condition(request.DIGEST))]))
    guard()
    receipt = kit.canonical(dict(
        schema="enable-owner-swap/v1", generation=ticket, hub_fingerprint=review["hub_fingerprint"],
        manifest_sha256=kit.sha(manifest), review_sha256=review_hash,
        image_digest=request.DIGEST, object_generation=gen, verified_at=clock.now()))
    _require(mail.create("owner/completion.json", receipt) is True)
    # The BMB lease ceases on delivery. An ACK is not a new approval or dispatch.
    wait = min(deadline, clock.now() + 30)
    while clock.now() < wait:
        _active(mail)
        ack = mail.read("bmb/ack.json", optional=True)
        if ack is not None:
            _require(ack == kit.canonical(dict(schema="enable-owner-delivered/v1",
                                               generation=ticket, review_sha256=review_hash,
                                               receipt_sha256=kit.sha(receipt)))
                     and clock.now() < wait)
            current()
            _require(mail.read("owner/completion.json") == receipt
                     and mail.read("owner/approval.json") == decision)
            _active(mail)
            _require(clock.now() < wait)
            return kit.sha(receipt)
        time.sleep(1)
    raise ValueError(_STOP)


def execute(mail, provider):
    """No automatic replay, resume, exception disclosure or alternative route."""
    try:
        return _execute(mail, provider)
    except Exception:
        raise ValueError(_STOP) from None


def _session(identity):
    # Apply no-replay behavior to metadata, downloads and multipart uploads.
    from google.auth.transport.requests import AuthorizedSession

    class FixedSession(AuthorizedSession):
        def request(self, method, url, **kwargs):
            parts = urlsplit(url)
            _require(parts.scheme == "https" and parts.netloc in (
                "storage.googleapis.com", "run.googleapis.com", "iam.googleapis.com"))
            kwargs["allow_redirects"] = False
            return super().request(method, url, **kwargs)

    session = FixedSession(identity, max_refresh_attempts=0)
    session.trust_env = False
    return session


def _environment(env):
    _require(not any(k.startswith(("GCE_METADATA_", "STORAGE_EMULATOR_", "GOOGLE_API_USE_"))
                     or k in ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
                              "CLOUD_STORAGE_EMULATOR_HOST", "GOOGLE_CLOUD_STORAGE_API_ENDPOINT")
                     for k in env))
    invocation.execution_path(env)


def main():
    try:
        _require(len(sys.argv) == 1 and sys.flags.isolated and os.geteuid() != 0)
        _environment(os.environ)
        from google.auth import compute_engine
        from google.cloud.storage import Client
        from .provider_io import Provider
        from .release_mail import ReleaseMail

        identity = compute_engine.Credentials()
        with _session(identity) as session:
            client = Client(project=kit.PROJECT, credentials=identity, _http=session,
                            client_options={"api_endpoint": _STORAGE})
            _require(client._connection.API_BASE_URL == _STORAGE)
            mail = ReleaseMail(client, "owner")
            _require(_doc(mail.read("reviewer/policy.json"))["executor_email"]
                     == identity.service_account_email)
            execute(mail, Provider(session, client, os.environ))
    except (Exception, KeyboardInterrupt):
        print(_STOP, file=sys.stderr)
        return 2
    print("Enable verified the switch and BMB received it. Worker readiness is separate.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
