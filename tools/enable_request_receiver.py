"""Enable-side request receipt only. No listener, grant, activation or retry."""
import hashlib
import os
from pathlib import Path
import time

from deploy.confidential.enable import request
from tools import enable_relay as relay


_INPUTS = {"channel.json", ".pending", "request.json"}
_STAGE = ".recording"
_ACK = "received.json"
_STOP = "Request unconfirmed. Preserve the session and reconcile; do not retry."


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def receive(directory, *, session, service):
    """Handle one request.json event. Return the recorded bytes, never permission.

    The trusted Enable service supplies the expected session independently
    of the mailbox. authenticate(session, raw) must freshly verify the sender,
    session, exact request and revocation outside it, holding that binding
    through publication. record_once(session, raw) must atomically enforce
    that binding, expiry and global one-use nonce/session rules, returning
    literal True only after the first durable commit. readback(session, nonce)
    must retrieve that committed record independently, not echo local bytes.
    Bound all callbacks by the original five-second acknowledgment window.
    """
    try:
        _require(request._identifier(session))
        auth, record, readback = service.authenticate, service.record_once, service.readback
        _require(all(map(callable, (auth, record, readback))))
        path = Path(directory)
        wall, tick = time.time(), time.monotonic()
        with relay._directory(path) as folder:
            _require(set(os.listdir(folder)) == _INPUTS)
            original = os.stat("request.json", dir_fd=folder, follow_symlinks=False)
            raw = request._read(folder, "request.json", links=2, expected=original)
            doc = request.parse(raw)
            previous, elapsed = wall, 0
            stamp = 0

            def check(*extra):
                nonlocal previous, elapsed, stamp
                relay._same(path, folder)
                active, checked = request._session(path, folder)
                _require(active == session and stamp <= checked)
                stamp = checked
                _require(set(os.listdir(folder)) == _INPUTS.union(extra))
                for name in (".pending", "request.json"):
                    _require(request._read(folder, name, links=2, expected=original) == raw)
                current = os.stat("request.json", dir_fd=folder, follow_symlinks=False)
                _require(os.path.samestat(current, original)
                         and current.st_ctime_ns == original.st_ctime_ns)
                now, age = time.time(), time.monotonic() - tick
                _require(doc["issued_at"] <= previous <= now < doc["issued_at"] + 5
                         and elapsed <= age < 5 and abs(now - wall - age) < 3)
                previous, elapsed = now, age

            check()
            _require(auth(session, raw) is True)
            check()
            # Persist a single attempt before dispatch. A crash or uncertain
            # response leaves the marker, not a second chance to register.
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
            with os.fdopen(os.open(_STAGE, flags, 0o600, dir_fd=folder), "wb") as out:
                os.fsync(folder)
                check(_STAGE)
                _require(record(session, raw) is True)
                check(_STAGE)
                saved = readback(session, doc["nonce"])
                _require(type(saved) is bytes and saved == raw)
                check(_STAGE)
                ack = request._wire(schema="enable-request-received/v1", session=session,
                                    nonce=doc["nonce"],
                                    request_sha256=hashlib.sha256(saved).hexdigest())
                _require(out.write(ack) == len(ack))
                out.flush()
                os.fsync(out.fileno())
                staged = os.fstat(out.fileno())
            _require(auth(session, raw) is True)
            check(_STAGE)
            _require(request._read(folder, _STAGE, expected=staged) == ack)
            relay._publish(folder, _STAGE, _ACK)  # Exclusive rename; never replace.
            check(_ACK)
            _require(request._read(folder, _ACK, expected=staged) == ack)
            return raw
    except Exception:
        raise ValueError(_STOP) from None
