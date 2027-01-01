"""Request one finite Enable v7 handoff. No approval, scheduling or cloud access.

Run with Python 3.11+ -ISB in an interactive terminal. Enable must already
provide the private, authenticated local channel. Its service must independently
verify the sender and a fresh session, consume the exact request once, enforce
expiry and revocation, and acknowledge only durable recording. Neither local
files nor a matching hash establish identity or authorize any change.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import time


PROJECT = "enable-biomodelbench"
PROVIDER = ("projects/599875669868/locations/global/workloadIdentityPools/"
            "bmb-s-84532079b7f86fc5/providers/attestation")
TASK = "he_cell_protein_v1"
NODE = "node_0fa3c7695885"
V7 = "daea50597cb964184d67bcb9dc2063b859ea5ca3e3df5cbf6fa7d7b6231f6b86"
OLD = "sha256:34b18861fe731d994b4efc88ea82040154ce7209674bb9e7701785ce52e8d518"
SOURCE = "ad0b6ae7c88a56b55a466f44d3130f17354aa13e"
DIGEST = "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc"
PROOF = "bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492"
TTL = 86400


def _require(ok):
    if not ok:
        raise ValueError("Enable request not confirmed.")


def _wire(**fields):
    return json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("ascii")


def _identifier(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{32}", value) and value != "0" * 32


def _request(nonce, issued_at):
    _require(_identifier(nonce) and type(issued_at) is int and 0 < issued_at < 2**63 - TTL)
    return _wire(schema="enable-cutover-request/v1", action="request-only",
                 nonce=nonce, issued_at=issued_at, expires_at=issued_at + TTL,
                 project=PROJECT, provider=PROVIDER, task=TASK, node=NODE,
                 v7_package_sha256=V7, slots=5, mode="initial-renewable-capable-validation",
                 intake="preserve-client-uploads-v2",
                 from_digest=OLD, source=SOURCE, digest=DIGEST, provenance_sha256=PROOF)


def issue():
    """Return canonical request bytes. This alone records and authorizes nothing."""
    return _request(secrets.token_hex(16), int(time.time()))


def parse(raw):
    """Check exact wire scope only. The authenticated receiver checks both clocks."""
    _require(type(raw) is bytes and 0 < len(raw) <= 1024)
    try:
        doc = json.loads(raw.decode("ascii"))
        _require(type(doc) is dict and raw == _request(doc.get("nonce"), doc.get("issued_at")))
        return doc
    except (ValueError, RecursionError):
        raise ValueError("Invalid Enable request.") from None


def _read(folder, name, *, links=1, expected=None, pending=False):
    try:
        before = os.stat(name, dir_fd=folder, follow_symlinks=False)
    except FileNotFoundError:
        if pending:
            return None  # Only an acknowledgment not yet published may wait.
        raise
    _require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid()
             and stat.S_IMODE(before.st_mode) == 0o600 and before.st_nlink == links
             and (expected is None or os.path.samestat(before, expected))
             and 0 < before.st_size <= 1024)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(name, flags, dir_fd=folder), "rb") as stream:
        _require(os.path.samestat(before, os.fstat(stream.fileno())))
        data = stream.read(1025)
    after = os.stat(name, dir_fd=folder, follow_symlinks=False)
    _require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns
             and len(data) == before.st_size)
    return data


def _session(path, folder):
    anchor = os.fstat(folder)
    _require(os.path.samestat(anchor, path.lstat()) and anchor.st_uid == os.geteuid()
             and stat.S_IMODE(anchor.st_mode) == 0o700)
    # An approved transport refreshes this one file by atomic replacement.
    # A rotation that races the read can be sampled once more. Never retry
    # a missing file, a malformed heartbeat or a change in place.
    def anchor_file():
        st = os.stat("channel.json", dir_fd=folder, follow_symlinks=False)
        _require(stat.S_ISREG(st.st_mode) and st.st_uid == os.geteuid()
                 and stat.S_IMODE(st.st_mode) == 0o600 and st.st_nlink == 1
                 and 0 < st.st_size <= 1024)
        return st

    before = anchor_file()
    try:
        raw = _read(folder, "channel.json", expected=before)
    except ValueError:
        after = anchor_file()
        _require(not os.path.samestat(before, after))
        raw = _read(folder, "channel.json", expected=after)
    doc = json.loads(raw.decode("ascii"))
    _require(type(doc) is dict)
    session, stamp = doc.get("session"), doc.get("checked_at")
    _require(_identifier(session) and type(stamp) is int and 0 < stamp <= time.time() < stamp + 15
             and raw == _wire(schema="enable-request-channel/v1",
                              session=session, checked_at=stamp))
    return session, stamp


def _foreground():
    fds = [stream.fileno() for stream in (sys.stdin, sys.stdout, sys.stderr)]
    _require(fds == [0, 1, 2] and len({os.fstat(n).st_rdev for n in fds}) == 1
             and all(os.isatty(n) and os.tcgetpgrp(n) == os.getpgrp() for n in fds))


def _confirm():
    _foreground()
    challenge = f"REQUEST {secrets.randbelow(1000000):06d}"
    print(f"Enable v7 | {PROJECT} | {TASK}\nReviewed source: {SOURCE}\n"
          f"Expected previous image: {OLD}\nRequested image: {DIGEST}\n"
          "Request one supervised switch to five isolated validation workers, valid for 24 hours.\n"
          "Keep incoming validations queued and final submissions registered.\n"
          "New uploads can finish later; they are not evaluations until committed.\n"
          "This does not approve access, pause scoring, start workers or authorize renewals.")
    answer = input(f"Type {challenge} to request: ")
    _foreground()
    return answer == challenge


def _submit(path, folder, *, standby=None):
    session, stamp = _session(path, folder)

    def current():
        nonlocal stamp
        active, checked = _session(path, folder)
        _require(active == session and checked >= stamp)
        if standby is not None:
            _require(standby(active, checked) is True)
        stamp = checked

    if standby is not None:
        current()
    _require(set(os.listdir(folder)) == {"channel.json"} and _confirm() is True)
    raw = issue()
    doc = parse(raw)
    expected = _wire(schema="enable-request-received/v1", session=session, nonce=doc["nonce"],
                     request_sha256=hashlib.sha256(raw).hexdigest())
    current()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(".pending", flags, 0o600, dir_fd=folder), "wb") as stream:
        _require(stream.write(raw) == len(raw))
        stream.flush()
        os.fsync(stream.fileno())
        written = os.fstat(stream.fileno())
    _require(set(os.listdir(folder)) == {"channel.json", ".pending"}
             and _read(folder, ".pending", expected=written) == raw)
    current()
    # Only this link signals a complete record. No replacement, deletion or retry.
    os.link(".pending", "request.json", src_dir_fd=folder, dst_dir_fd=folder,
            follow_symlinks=False)
    os.fsync(folder)
    deadline = time.monotonic() + 5
    for _ in range(51):
        current()
        remaining = deadline - time.monotonic()
        _require(0 < remaining <= 5)
        ack = _read(folder, "received.json", pending=True)
        if ack is None:
            time.sleep(min(0.1, remaining))
            continue
        _require(ack == expected and set(os.listdir(folder)) == {
            "channel.json", ".pending", "request.json", "received.json"})
        for name in ("request.json", ".pending"):
            _require(_read(folder, name, links=2, expected=written) == raw)
        current()
        _require(0 < deadline - time.monotonic() <= 5)
        # The optional foreground flow continues with the exact acknowledged
        # request. The standalone CLI still ends here, without approving it.
        return session, stamp, raw
    raise TimeoutError


def main():
    try:
        _require(sys.version_info >= (3, 11) and sys.flags.isolated and sys.flags.no_site
                 and sys.dont_write_bytecode and len(sys.argv) == 1 and os.name == "posix"
                 and os.getuid() == os.geteuid() != 0)
        home = Path.home()
        path = home / ".bmb-enable-request"
        _require(path.is_absolute() and path.resolve(strict=True) == path
                 and home.stat().st_uid == os.geteuid() and not home.stat().st_mode & 0o022)
        folder = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            _submit(path, folder)
        finally:
            os.close(folder)
        print("Request recorded. It expires in 24 hours. No approval or switch. "
              "You can close this window.")
        return 0
    except (Exception, KeyboardInterrupt):
        print("The request may already be recorded. Do not retry. Check with Enable. "
              "This command grants no approval.",
              file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
