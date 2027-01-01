"""One pre-armed receipt → one supervised Enable handoff. No default listener.

The independent change authority must already operate an authenticated delivery
channel. Mirror ONLY the completed owner receipt to <inbox>/<ticket>/; do not
mount a partner folder or grant bucket access to the Hub. This is a trigger,
not proof. There is no directory scan, upload endpoint or generic apply path.
"""

import hashlib
import os
from pathlib import Path
import stat

from bmb_eval import enable_lanes as lanes, enable_once, enable_shared as enable
from tools import enable_handoff as handoff
from tools.enable_place_once import Placement


FILE = "swap-completion.json"


def _require(condition):
    if not condition:
        raise ValueError("Enable receipt unconfirmed; retain holds and reconcile.")


def _read(directory, name):
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
    try:
        fd = os.open(name, flags, dir_fd=directory)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(f.fileno())
        _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
                 and not st.st_mode & 0o077 and 0 < st.st_size <= 1024)
        raw = f.read(1025)
        after = os.stat(name, dir_fd=directory, follow_symlinks=False)
        _require(os.path.samestat(st, after) and st.st_size == len(raw) == after.st_size
                 and st.st_mtime_ns == after.st_mtime_ns)
    return raw


def decode(request, raw):
    """Validate the complete wire representation, including identity and age."""
    _require(type(raw) is bytes and 0 < len(raw) <= 1024)
    data = lanes._loads(raw.decode("ascii"))
    _require(type(data) is dict)
    c = handoff.Completion(data["object_generation"], data["verified_at"],
                           hashlib.sha256(raw).hexdigest())
    # Reconstruct the only acceptable canonical receipt from the already-armed
    # scope. Even alternate whitespace, another release or extra fields fail.
    handoff._receipt(request, c, handoff.time.time())
    return c


def _inventory(authority, request, completion):
    """Require independent attested inventories, not just the Hub's accepting bit.

    The signed worker includes held IDs and task contracts in its heartbeat.
    The Hub stores neither. An approved verifier must compare them at source
    and return only the empty-inventory assertion and contract digest.
    """
    expected = [
        dict(lane=i, boot=boot, empty=True, contract={enable.TASK: enable_once.CONTRACT})
        for i, boot in enumerate(handoff._validate(request)["boots"])
    ]
    now = handoff.time.time()
    evidence = authority.initial_inventories(request, completion)
    checked = evidence["checked_at"]
    _require(type(checked) is int and max(completion.verified_at, int(now) - 30) <= checked
             <= handoff.time.time() < checked + 30)
    _require(lanes.digest(evidence) == lanes.digest(dict(
        manifest_sha256=request.manifest_sha256, receipt_sha256=completion.receipt_sha256,
        checked_at=checked, lanes=expected,
    )))
    return checked


def watch(store, request, *, inbox, authority, transport):
    """Wait for one authorized cut, returning only after the five-worker gate.

    Precondition: a reviewed and armed handoff.Request, fresh private inbox and
    approved delivery service. authority.monitoring(request) verifies the active
    lease, operator freeze AND authenticated channel before inviting the owner.
    authority.authenticate(request, raw) checks exact origin and bytes outside
    the local folder. Neither can trust a file or digest alone. verify_current
    and still_authorized follow enable_handoff.run; the latter must be local.
    Placement additionally requires the contracts in enable_place_once.
    """
    return _watch(store, request, inbox, authority, transport, Placement)


def watch_wave(store, request, *, inbox, authority, transport, _on_polling=None):
    """Separate approval required to overlap provisioning. Never a fallback."""
    from tools.enable_place_wave import WavePlacement

    handoff._validate(request)
    approve = getattr(authority, "wave_approved", None)
    _require(callable(approve) and handoff._call(approve, request) is True)
    return _watch(store, request, inbox, authority, transport, WavePlacement, _on_polling)


def _watch(store, request, inbox, authority, transport, placement, on_polling=None):
    handoff._validate(request)
    _require(all(callable(getattr(authority, k, None)) for k in (
        "monitoring", "authenticate", "verify_current", "still_authorized", "initial_inventories",
        "approved_zones", "current", "ready", "initial_polls")))
    _require(all(callable(getattr(transport, k, None)) for k in ("inventory", "observe")))
    _require(all(callable(f) for f in placement.interfaces(authority, transport)))
    path = Path(inbox) / request.ticket
    _require(path.is_absolute() and path.resolve(strict=True) == path)
    directory = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        initial = os.fstat(directory)

        def receive(r):
            st = path.lstat()
            _require(os.path.samestat(initial, st) and st.st_uid == os.geteuid()
                     and not st.st_mode & 0o077 and authority.monitoring(r) is True)
            return _read(directory, FILE)

        def poll(r):
            nonlocal on_polling
            if on_polling is not None:
                notify, on_polling = on_polling, None
                _require(receive(r) is None and handoff.status(store, r) == "polling")
                _require(notify(r) is True)
            raw = receive(r)
            if raw is None:
                return None
            completion = decode(r, raw)
            _require(authority.authenticate(r, raw) is True)
            return completion

        checked_at = None

        def verify(r, c, phase):
            nonlocal checked_at
            # The independently authenticated approval is checked afresh even
            # if the operator has not observed any changes in the local copy.
            raw = receive(r)
            _require(raw and hashlib.sha256(raw).hexdigest() == c.receipt_sha256
                     and authority.authenticate(r, raw) is True)
            _require(authority.verify_current(r, c, phase) is True)
            if phase == "ready":
                checked_at = _inventory(authority, r, c)
            return True

        def authorized(r, c, phase):
            # Also check after poll verification and on the last guard under
            # lock. The inventory can expire while either step is in progress.
            if authority.still_authorized(r, c, phase) is not True:
                return False
            return phase != "ready" or (checked_at is not None
                                        and checked_at <= handoff.time.time() < checked_at + 30)

        _require(handoff._call(receive, request) is None)
        return handoff.run(store, request, zones=request.zones, poll_completion=poll,
                           initial_polls=authority.initial_polls,
                           still_authorized=authorized,
                           verify_current=verify, place_once=placement(authority, transport))
    finally:
        os.close(directory)
