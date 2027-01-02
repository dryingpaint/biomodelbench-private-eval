"""Post-retirement commitments for one Enable v7 decision. No transport or CLI.

The independent Enable verifier owns the read-only Provider and the original
retirement evidence. Its supervisor must hold the exclusive freeze throughout
this observation and the later cut. Send only Handle over the separately
authenticated supervisor channel. Neither the handle nor a digest is a grant.
"""
import time
from typing import NamedTuple

from deploy.confidential.enable import approve as kit, cloud_observe as cloud, once, provider_io


_STOP = "Enable snapshot unconfirmed. Keep the hold and reconcile; never replay."
_AGE = 15
_LIMIT = 64 * 1024 * 1024


class Retirement(NamedTuple):
    """Fresh independent receipt, not a VM status or the later packet wrapper.

    record_sha256 is the underlying decision's digest used as record_sha256
    in retirement.json. checked_at belongs to that attestation; never redate it.
    """
    ticket: str
    approval_sha256: str
    binding_sha256: str
    record_sha256: str
    checked_at: int
    final_saved: bool
    retired: bool
    writers_fenced: bool


class Handle(NamedTuple):
    ticket: str
    approval_sha256: str
    binding_sha256: str
    retirement_sha256: str
    seed_generation: str
    seed_sha256: str
    v7_generation: str
    wrapped_generation: str


class Pins(NamedTuple):
    seed_generation: str
    seed_sha256: str
    v7_generation: str
    wrapped_generation: str


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _hash(value):
    return kit.matches(value, r"[a-f0-9]{64}") and value != "0" * 64


def _window(raw, binding, ticket, receipt):
    event = once.parse(raw)
    _require(type(receipt) is Retirement and len(receipt) == len(Retirement._fields)
             and receipt.final_saved is True
             and receipt.retired is True and receipt.writers_fenced is True
             and type(receipt.checked_at) is int and event["issued_at"] <= receipt.checked_at)
    _require(kit.matches(ticket, r"[a-f0-9]{32}") and ticket != "0" * 32
             and _hash(binding) and all(type(v) is str for v in receipt[:4])
             and receipt[:3] == (ticket, kit.sha(raw), binding)
             and _hash(receipt.record_sha256) and len(set(receipt[1:4])) == 3)
    # The owner stops waiting an hour before the conditional decision expires.
    end = min(receipt.checked_at + _AGE, event["expires_at"] - 3600)
    start, tick = time.time(), time.monotonic()
    previous, elapsed = start, 0

    def check():
        nonlocal previous, elapsed
        wall, age = time.time(), time.monotonic() - tick
        _require(receipt.checked_at <= start <= previous <= wall and elapsed <= age
                 and abs(wall - start - age) < 3 and max(wall, start + age) < end)
        previous, elapsed = wall, age

    check()
    return check


def _metadata(get):
    # Same projections as cloud.initial, retaining the current generations
    # for comparison across the single generation-pinned local read.
    identity = cloud._identity(get, kit.OLD, None)
    _require(not cloud._versions(get, deleted=True) and not cloud._versions(get, deleted=False))
    generations = []
    for name in (kit.SEED, kit.SHARDS, kit.WRAPPED):
        row = cloud._object(get, name)
        _require(row.keys() == {"name", "bucket", "generation"})
        generations.append(row["generation"])
    return kit.canonical(identity), tuple(generations)


def observe(provider, raw, binding, ticket, *, receipt, authorize, approve):
    """Enable only. Call once, outside Hub locks, after the final save and retirement.

    authorize(receipt) is a bounded local check of the exact independent
    receipt, live decision, exclusive reservation, writer retirement and veto.
    approve(receipt, handle) must independently confirm all four observed pins
    against that evidence, including the saved ledger, before allowing export.
    Neither callback may infer approval from these arguments.
    """
    try:
        check = _window(raw, binding, ticket, receipt)
        _require(type(provider) is provider_io.Provider
                 and callable(authorize) and callable(approve))

        def guard():
            check()
            _require(authorize(receipt) is True)
            check()

        def get(url, params):
            guard()
            return provider.get(url, params)

        before = _metadata(get)
        seed, v7, wrapped = before[1]
        guard()
        # Only the opaque accounting snapshot. Never read keys, shards or a
        # model, and never put bytes or provider metadata in a callback.
        digest = kit.sha(provider._read(kit.SEED, seed, _LIMIT))
        guard()
        _require(_metadata(get) == before)
        guard()
        handle = Handle(*receipt[:4], seed, digest, v7, wrapped)
        _require(approve(receipt, handle) is True)
        guard()
        return handle
    except Exception:
        pass  # Do not retain a provider exception or its private response as context.
    raise ValueError(_STOP)


def consume(handle, raw, binding, ticket, *, receipt, current):
    """Use the four pins only within the original receipt's short window.

    current(receipt, handle) must locally authenticate the exact approved pair
    against the independent supervisor's record (including original checked_at)
    and confirm the exclusive, unrevoked reservation. No mailbox or remote I/O.
    Use retirement_sha256 as the underlying record_sha256, not the wrapper hash.
    """
    try:
        check = _window(raw, binding, ticket, receipt)
        _require(type(handle) is Handle and len(handle) == len(Handle._fields)
                 and all(type(v) is str for v in handle)
                 and handle[:4] == receipt[:4] and _hash(handle.seed_sha256)
                 and kit.generation(handle.seed_generation) and kit.generation(handle.v7_generation)
                 and kit.generation(handle.wrapped_generation))
        _require(current(receipt, handle) is True)
        check()
        return Pins(*handle[4:])
    except Exception:
        pass
    raise ValueError(_STOP)
