"""Operator-side file adapter only. No listener, credentials, placement or retry.

The approved application must authenticate both peers independently. It may
deliver ONLY the five files in the directory returned by stage(), never the
outbox or a staging directory. The reverse channel sends just the raw receipt;
its origin must remain independently verifiable by enable_exchange.watch.
The ACK confirms durable delivery, not acceptance, approval or worker readiness.
On any uncertainty preserve the freeze and reconcile; never rerun the switch.
"""
from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import secrets
import stat
import sys
from types import MappingProxyType

from bmb_eval import enable_lanes as lanes, scorer_drain as cut
from deploy.confidential.enable import approve as kit
from tools import enable_exchange as exchange, enable_handoff as handoff


_LIMITS = {kit.FILE: 1024, "review.json": 16384, "retirement.json": 16384,
           "readiness.json": 16384, "provenance.json": 65536}


def _require(ok):
    if not ok:
        raise ValueError("Unconfirmed Enable relay")


def _guard(store, request, authority):
    """Recheck the live freeze and both clocks; no callback under a Hub lock."""
    config = handoff._validate(request)
    previous = handoff.time.time()
    offset = handoff.time.monotonic() - previous
    deadline = min(request.expires_at, request.armed_at + 900)

    def check():
        nonlocal previous
        _require(handoff.status(store, request) == "polling")
        _require(authority.monitoring(request) is True)
        _require(cut.enable_pool_fingerprint(store, request.ticket, config) == request.fingerprint)
        _require(handoff.status(store, request) == "polling")
        now = handoff.time.time()
        elapsed = handoff.time.monotonic() - offset
        _require(request.armed_at <= previous <= now < deadline and elapsed < deadline
                 and abs(elapsed - now) < 3)
        previous = now
        return max(now, elapsed)

    check()
    return check


def _verify(request, records):
    """Check exact public pins before exposing any bytes to the delivery service."""
    _require(all(type(k) is str for k in records) and records.keys() == _LIMITS.keys())
    for name, limit in _LIMITS.items():
        _require(type(records[name]) is bytes and 0 < len(records[name]) <= limit)
    _require(records[kit.FILE] == request.config.encode("ascii"))
    _require(kit.sha(records["review.json"]) == request.review_sha256)
    proof = records["provenance.json"]
    _require(kit.sha(proof) == handoff.PROOF)
    pins = dict(generation=request.ticket, hub_fingerprint=request.fingerprint,
                manifest_sha256=request.manifest_sha256)
    expected = dict(pins, source=kit.REPO + handoff.SOURCE, image=kit.IMAGE + handoff.DIGEST,
                    provenance_sha256=handoff.PROOF, v7_package_sha256=kit.V7)
    decisions = set()
    for kind in ("retirement", "readiness"):
        raw = records[kind + ".json"]
        obj = lanes._loads(raw.decode("ascii"))
        ref = obj["record_sha256"]
        _require(handoff._hash(ref)
                 and raw == kit.canonical(dict(pins, kind=kind, record_sha256=ref)))
        decisions.add(ref)
        expected[kind + "_sha256"] = kit.sha(raw)
    _require(len(decisions) == 2)
    review = lanes._loads(records["review.json"].decode("ascii"))
    for name in ("v7_generation", "wrapped_generation"):
        _require(kit.generation(review[name]))
        expected[name] = review[name]
    issued, expires = review["issued_at"], review["expires_at"]
    _require(type(issued) is int and type(expires) is int
             and 0 < issued <= request.armed_at < request.expires_at == expires <= issued + 3600)
    expected.update(issued_at=issued, expires_at=expires)
    _require(records["review.json"] == kit.canonical(expected))
    _require(kit.build_verifier()(proof, source=expected["source"],
                                  digest=handoff.DIGEST) == handoff.PROOF)
    return issued


def _same(path, fd):
    _require(path.is_absolute() and path.resolve(strict=True) == path)
    info = path.lstat()
    _require(stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700
             and info.st_uid == os.geteuid() and os.path.samestat(info, os.fstat(fd)))


@contextmanager
def _directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _same(path, fd)
        yield fd
    finally:
        os.close(fd)


def _check(fd, name, raw):
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd),
                   "rb") as src:
        before = os.fstat(src.fileno())
        _require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid()
                 and stat.S_IMODE(before.st_mode) == 0o600 and before.st_nlink == 1
                 and before.st_size == len(raw) and src.read(len(raw) + 1) == raw)
        after = os.stat(name, dir_fd=fd, follow_symlinks=False)
        _require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns)


def _write(fd, name, raw):
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(name, flags, 0o600, dir_fd=fd), "wb") as out:
        _require(out.write(raw) == len(raw))
        out.flush()
        os.fsync(out.fileno())
    _check(fd, name, raw)


def _contents(folder, packet):
    _require(set(os.listdir(folder)) == _LIMITS.keys())
    for name, raw in packet.items():
        _check(folder, name, raw)


def _publish(fd, old, new):
    # The watcher refuses files with two links. A link/unlink pair can race it;
    # plain rename would overwrite an earlier receipt. Fail closed elsewhere.
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "linux":
        rename, flag = libc.renameat2, 1  # RENAME_NOREPLACE
    elif sys.platform == "darwin":
        rename, flag = libc.renameatx_np, 4  # RENAME_EXCL
    else:
        raise ValueError("Exclusive rename unavailable")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    _require(rename(fd, old.encode("ascii"), fd, new.encode("ascii"), flag) == 0)
    os.fsync(fd)


def _window(store, request, records, authority):
    _require(type(records) is dict)
    packet = MappingProxyType(records.copy())
    polling = _guard(store, request, authority)
    issued = _verify(request, packet)

    def confirm():
        _require(authority.approve_export(request, packet) is True)
        now = polling()
        _require(now < issued + 900)
        return now

    return packet, issued, confirm


def lease(store, request, *, records, authority):
    """One short-lived heartbeat for the approved authenticated channel.

    Issue about every 5 seconds ONLY while both decisions, live freeze, channel
    and independent change authority are continuously verified. approve_export
    must freshly check these (including revocation) on every call. Never cache
    or re-date this result. Stop the stream on any ambiguity or withdrawal.

    No listener or signing here: these bytes alone grant nothing. The receiver
    must check origin, exact ticket, review and expiry, plus age under 15 seconds
    and the 15-minute start limit immediately before each irreversible operation.
    """
    try:
        before = handoff.time.monotonic()
        _, _, confirm = _window(store, request, records, authority)
        confirm()
        checked = int(handoff.time.time())
        now = confirm()
        _require(0 <= handoff.time.monotonic() - before < 5)
        _require(request.armed_at <= checked <= now < checked + 5)
        return kit.canonical(dict(schema="enable-owner-window/v1", generation=request.ticket,
                                  review_sha256=request.review_sha256, checked_at=checked,
                                  expires_at=request.expires_at))
    except Exception:
        raise ValueError("Enable window unconfirmed; preserve holds and reconcile.") from None


def stage(store, request, *, records, outbox, authority):
    """Publish one fixed ticket packet to an existing private delivery root.

    approve_export(request, records) must verify the live, independently
    authenticated peer, scope, build, decisions, revocation and freeze against
    the supplied read-only mapping. No approval originals belong in this API.
    Supply both decision wrappers in canonical form BEFORE generating review.
    The service must keep its lease and recheck it at the actual transfer.
    """
    try:
        packet, issued, confirm = _window(store, request, records, authority)

        def margin():
            now = confirm()
            _require(now < issued + 900 - 120 and now + 180 <= request.expires_at)

        margin()
        root = Path(outbox)
        with _directory(root) as parent:
            tmp = ".pending-" + secrets.token_hex(16)
            os.mkdir(tmp, 0o700, dir_fd=parent)
            with _directory(root / tmp) as folder:
                for name, raw in packet.items():
                    _write(folder, name, raw)
                os.fsync(folder)
                margin()
                _same(root, parent)
                _same(root / tmp, folder)
                _contents(folder, packet)
                _publish(parent, tmp, request.ticket)
                _same(root, parent)
                _same(root / request.ticket, folder)
                _contents(folder, packet)
                return root / request.ticket
    except Exception:
        raise ValueError("Enable packet unconfirmed; preserve holds and reconcile.") from None


def deliver(store, request, raw, *, inbox, authority):
    """Atomically deliver authenticated bytes; ACK only after sync and readback.

    The approved channel must bind the sender to this exact ticket and body,
    retain the independent attestation through readiness, and never forward
    partial files, owner output, credentials or a transport-provided filename.
    """
    try:
        _require(type(raw) is bytes and 0 < len(raw) <= 1024)
        polling = _guard(store, request, authority)
        completion = exchange.decode(request, raw)
        _require(authority.authenticate(request, raw) is True)
        path = Path(inbox) / request.ticket
        with _directory(path) as folder:
            tmp = ".pending-" + secrets.token_hex(16)
            _write(folder, tmp, raw)
            _require(authority.authenticate(request, raw) is True)
            _require(polling() <= completion.verified_at + 120)
            _require(exchange.decode(request, raw) == completion)
            _same(path, folder)
            _check(folder, tmp, raw)
            _publish(folder, tmp, exchange.FILE)
            # The watcher may already have advanced; this is a delivery ACK
            # only. Never require or infer a placement outcome from this file.
            _same(path, folder)
            _check(folder, exchange.FILE, raw)
            return kit.canonical(dict(schema="enable-owner-delivered/v1", generation=request.ticket,
                                      review_sha256=request.review_sha256,
                                      receipt_sha256=completion.receipt_sha256))
    except Exception:
        raise ValueError("Enable delivery unconfirmed; preserve holds and reconcile.") from None
