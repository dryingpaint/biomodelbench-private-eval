"""Enable v7: one *foreground* terminal, from request to administrator decision.

This optional mode requires an independently provisioned, authenticated
operator channel. Nothing here supplies one, authorizes a change, installs a
service or launches a worker. Never schedule this command. See
docs/enable-foreground.md. Use Python 3.11+ -ISB with verified local files.
"""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import time
import types


PINS = {
    "request.py": "5ff762071a023c1fd98db75f7f37654693056b30a7d6048c90ac1d0011085030",
    "start.py": "4f2f7394ff69e59e42405aa666bbbcb42c649f95c1657e7a01fb43da03900c98",
}


def require(ok):
    if not ok:
        raise ValueError("Enable foreground session unconfirmed.")


def load(name):
    """Only the two operator-installed siblings. No imports from the exchange."""
    expected = PINS[name]
    path = Path(__file__).resolve(strict=True).with_name(name)
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and 0 < st.st_size <= 65536)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        require(os.path.samestat(st, os.fstat(f.fileno())))
        body = f.read(65537)
    require(hashlib.sha256(body).hexdigest() == expected)
    mod = types.ModuleType("enable_" + name[:-3])
    mod.__file__ = str(path)
    exec(compile(body, str(path), "exec"), mod.__dict__)
    return mod


def run(home, request, start):
    start.foreground()
    require((request.DIGEST, request.PROOF) == (start.DIGEST, start.PROOF))
    box = home / ".bmb-enable-request"
    relay = home / ".bmb-enable-handoff"
    anchors = {p: start.private(p) for p in (box, relay, relay / "outgoing", relay / "replies")}
    fd = os.open(box, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        # Exclude a second local foreground and give the channel an immediate
        # disconnect signal on exit. This lock is not proof of attendance.
        standby = relay / "standby.json"
        start.read(standby)
        owner = os.open(standby, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            serve(request, start, home, box, relay, anchors, fd, os.fstat(owner))
        finally:
            os.close(owner)
    finally:
        os.close(fd)


def serve(request, start, home, box, relay, anchors, fd, locked):
    # Standby explicitly opts this session into a foreground change. The old
    # request-only channel must not be mistaken for this route.
    session, initial = request._session(box, fd)
    standby = start.wire(schema="enable-foreground-standby/v1", session=session,
                         digest=start.DIGEST)
    marker = relay / "offer.json"

    def check():
        start.foreground()
        for path, anchor in anchors.items():
            require(os.path.samestat(anchor, start.private(path)))
        require(start.read(relay / "standby.json") == standby)
        require(os.path.samestat(locked, (relay / "standby.json").lstat()))

    def available(active, checked):
        check()
        return active == session and checked >= initial and checked <= time.time() < checked + 15

    check()
    require(set(os.listdir(relay)) == {"standby.json", "outgoing", "replies"})
    require(not os.listdir(relay / "outgoing") and not os.listdir(relay / "replies"))
    print("Leave this terminal open. Request first, then confirm the actual change only"
          " when ready. No change is authorized by the request.", flush=True)
    accepted, stamp, raw = request._submit(box, fd, standby=available)
    require(accepted == session and stamp >= initial)
    doc = request.parse(raw)
    nonce, fingerprint = doc["nonce"], start.sha(raw)
    ack = start.wire(schema="enable-request-received/v1", session=session, nonce=nonce,
                     request_sha256=fingerprint)
    original = os.stat("request.json", dir_fd=fd, follow_symlinks=False)
    wall, tick = time.time(), time.monotonic()
    previous, elapsed = wall, 0
    require(doc["issued_at"] <= wall < doc["issued_at"] + 5)

    def live(*, waiting=False):
        nonlocal stamp, previous, elapsed
        check()
        who, at = request._session(box, fd)
        require(who == session and stamp <= at)
        prior = stamp
        stamp = at
        require(set(os.listdir(fd)) == {"channel.json", "request.json", ".pending", "received.json"})
        for name in ("request.json", ".pending"):
            require(request._read(fd, name, links=2, expected=original) == raw)
        require(request._read(fd, "received.json") == ack)
        now, age = time.time(), time.monotonic() - tick
        require(previous <= now < doc["expires_at"] and elapsed <= age
                and abs(now - wall - age) < 3 and at <= now < at + 15)
        # While watching for an offer, never bridge a gap using a new pulse.
        # The independent channel must enforce continuity through human input.
        require(not waiting or now < prior + 15)
        previous, elapsed = now, age
        return now

    print("Request recorded. Waiting for a safe window. Keep this terminal open."
          " No scoring change yet. You will need the two independent verification"
          " values and a final confirmation.", flush=True)
    stop = doc["expires_at"] - 3600
    notice = wall + 300
    # Wait here, never inside an operator transaction or after a failed offer.
    while True:
        now = live(waiting=True)
        require(now < stop)
        if os.path.lexists(marker):
            break
        if now >= notice:
            print("Still waiting. No change requested from Google.", flush=True)
            notice = now + 300
        time.sleep(min(1.0, stop - now))

    # The authenticated relay publishes this immutable association last.
    # A missing or mismatched packet is terminal; never try another offer.
    offer = start.read(marker)
    original_offer = marker.lstat()
    review_bytes = start.read(relay / "incoming" / "review.json", 16384)
    review = json.loads(review_bytes)
    require(type(review["issued_at"]) is int and type(review["expires_at"]) is int
            and doc["issued_at"] <= review["issued_at"] <= live(waiting=True) < stop
            and review["expires_at"] <= doc["expires_at"])

    def match(generation, review_sha256):
        require(start.sha(review_bytes) == review_sha256)
        require(os.path.samestat(original_offer, marker.lstat()))
        require(start.read(marker) == offer == start.wire(
            schema="enable-foreground-window/v1", session=session, nonce=nonce,
            request_sha256=fingerprint, generation=generation, review_sha256=review_sha256))
        live()
        return True

    start.handoff(home, match=match)


def main():
    try:
        require(os.name == "posix" and sys.version_info >= (3, 11)
                and sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode
                and len(sys.argv) == 1 and os.getuid() == os.geteuid() != 0)
        home = Path.home()
        st = home.lstat()
        require(home.is_absolute() and home.resolve(strict=True) == home
                and stat.S_ISDIR(st.st_mode) and st.st_uid == os.geteuid()
                and not st.st_mode & 0o022)
        if not all(os.path.lexists(home / p) for p in (
                ".bmb-enable-request/channel.json", ".bmb-enable-handoff/standby.json")):
            print("Enable operator channel unavailable. No request submitted by this invocation."
                  " Contact your operator.", file=sys.stderr)
            return 2
        run(home, load("request.py"), load("start.py"))
        return 0
    except (Exception, KeyboardInterrupt, SystemExit):
        print("STOP. Session or confirmation incomplete. Preserve all records and any holds."
              " Do not rerun. Contact both operators.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
