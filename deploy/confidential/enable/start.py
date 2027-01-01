"""Integrity-pinned Enable administrator entrypoint. No installer or credentials.

The pre-authorized private channel provides data only; it cannot select code,
URLs, the helper arguments or the files sent back. Keep the local journal and
all holds after any ambiguous outcome. See docs/enable-guided-swap.md.
"""
from contextlib import chdir
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import time
import types


COMMIT = "fe8bfe5cedc474f4a7bfa69058c21b7553b723e6"
CODE = {
    "approve.py": "af83d5d099ed1083dc08702af2a0e0dd76fb65da9829e07d63fe8605dc4e778b",
    "observe.py": "ce044d1f1c07a7d4e3f63c4d293a31966717752e98a5d577e58954f2eb7d9aea",
    "verify_build.py": "d518db6f6047eb457330ff68a6c0cbb585fd565de865efe6c329048af3704a0e",
    "swap.py": "b9d09673c15a2ddd45b08b802a42c623a03e9b97cbb229acff17cdabf76030fe",
}
MANIFEST = "enable-pool-v1.json"
DATA = {MANIFEST: 1024, "review.json": 16384, "retirement.json": 16384,
        "readiness.json": 16384, "provenance.json": 65536}
PROOF = "bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492"
DIGEST = "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc"
RECEIPT = "swap-completion.json"


def require(ok):
    if not ok:
        raise ValueError("Unconfirmed Enable window.")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def wire(**fields):
    return json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("ascii")


def download(name):
    pin = CODE[name]
    conn = http.client.HTTPSConnection("raw.githubusercontent.com", timeout=15)
    path = f"/dryingpaint/biomodelbench-private-eval/{COMMIT}/deploy/confidential/enable/{name}"
    try:
        conn.request("GET", path)
        reply = conn.getresponse()
        require(reply.status == 200)
        data = reply.read(65537)
        require(len(data) <= 65536 and sha(data) == pin)
        return data
    finally:
        conn.close()


def private(path):
    st = path.lstat()
    require(path.is_absolute() and path.resolve(strict=True) == path
            and stat.S_ISDIR(st.st_mode) and st.st_uid == os.geteuid()
            and stat.S_IMODE(st.st_mode) == 0o700)
    return st


def read(path, limit=1024):
    private(path.parent)
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode) and stat.S_IMODE(before.st_mode) == 0o600
            and before.st_uid == os.geteuid() and before.st_nlink == 1 and 0 < before.st_size <= limit)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        require(os.path.samestat(before, os.fstat(f.fileno())))
        data = f.read(limit + 1)
    after = path.lstat()
    require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns
            and len(data) == before.st_size)
    return data


def sync(folder):
    fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(path, data):
    private(path.parent)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        require(f.write(data) == len(data))
        f.flush()
        os.fsync(f.fileno())
    sync(path.parent)
    require(read(path, len(data)) == data)


def packet(folder):
    private(folder)
    require(set(os.listdir(folder)) == set(DATA))
    files = {name: read(folder / name, size) for name, size in DATA.items()}
    require(sha(files["provenance.json"]) == PROOF)
    return files


def pulse(path):
    # Only the lease is periodically replaced. On a demonstrable atomic
    # replacement, sample the new file once. No retry of a missing lease,
    # failed authorization, malformed body or any provider action.
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode) and stat.S_IMODE(before.st_mode) == 0o600
            and before.st_uid == os.geteuid() and before.st_nlink == 1)
    try:
        return read(path)
    except ValueError:
        require(not os.path.samestat(before, path.lstat()))
        return read(path)


def foreground():
    fds = [stream.fileno() for stream in (sys.stdin, sys.stdout, sys.stderr)]
    require(fds == [0, 1, 2] and len({os.fstat(n).st_rdev for n in fds}) == 1)
    require(all(os.isatty(n) and os.tcgetpgrp(n) == os.getpgrp() for n in fds))


def confirm():
    foreground()
    challenge = f"SWAP {secrets.randbelow(1000000):06d}"
    return input(f"Type {challenge} to continue: ") == challenge


def run_owner(work, current):
    raw = read(work / "swap.py", 65536)
    require(sha(raw) == CODE["swap.py"])
    owner = types.ModuleType("reviewed_owner")
    owner.__file__ = str(work / "swap.py")
    with chdir(work):
        exec(compile(raw, owner.__file__, "exec"), owner.__dict__)
        owner.switch(owner.load_observer(), guard=current, confirm=confirm)


def receipt(work, files, ticket):
    # Reconstruct the one allowed reply. Never relay arbitrary local bytes.
    raw = read(work / RECEIPT)
    doc = json.loads(raw)
    review = json.loads(files["review.json"])
    generation, at = doc["object_generation"], doc["verified_at"]
    review_hash = sha(files["review.json"])
    require(read(work / "swap-started.json") == wire(
        generation=ticket, review_sha256=review_hash))
    require(read(work / "swap-created.json") == wire(
        object_generation=generation, review_sha256=review_hash))
    require(type(generation) is str and re.fullmatch("[1-9][0-9]{0,18}", generation)
            and int(generation) < 2**63 and type(at) is int)
    require(type(review["hub_fingerprint"]) is str
            and re.fullmatch("[a-f0-9]{64}", review["hub_fingerprint"]))
    require(raw == wire(
        schema="enable-owner-swap/v1", generation=ticket,
        hub_fingerprint=review["hub_fingerprint"], review_sha256=review_hash,
        manifest_sha256=sha(files[MANIFEST]), image_digest=DIGEST,
        object_generation=generation, verified_at=at,
    ))
    now = int(time.time())
    require(review["issued_at"] <= at <= now < min(
        at + 90, review["expires_at"], review["issued_at"] + 900))
    return raw


def handoff(home, *, match=None):
    # Only these private relay paths participate. The operator never receives
    # a partner directory, cloud login, key, bucket data, or local checkpoint.
    relay = home / ".bmb-enable-handoff"
    incoming, outgoing, replies = (relay / n for n in ("incoming", "outgoing", "replies"))
    anchors = {p: private(p) for p in (relay, incoming, outgoing, replies)}
    files = packet(incoming)
    review = json.loads(files["review.json"])
    ticket = review["generation"]
    require(type(ticket) is str and re.fullmatch("[a-f0-9]{32}", ticket))
    require(review["generation"] == json.loads(files[MANIFEST])["generation"]
            and sha(files[MANIFEST]) == review["manifest_sha256"]
            and review["provenance_sha256"] == PROOF
            and all(sha(files[k + ".json"]) == review[k + "_sha256"]
                    for k in ("retirement", "readiness")))

    # Extra veto for the foreground request path. Never replaces any of the
    # guided flow checks or the administrator's independent confirmations.
    def association():
        if match is not None:
            require(match(ticket, sha(files["review.json"])) is True)

    association()
    target = outgoing / ticket
    ack = replies / (ticket + ".json")

    wall, mono = time.time(), time.monotonic()
    last = 0

    def clock():
        now = time.time()
        require(wall <= now and abs((now - wall) - (time.monotonic() - mono)) < 3)
        require(type(review["issued_at"]) is int and type(review["expires_at"]) is int
                and review["issued_at"] <= now
                < min(review["issued_at"] + 900, review["expires_at"]))
        return now

    def current(*, publishing=False, accepting=False):
        nonlocal last
        foreground()
        association()
        for directory, original in anchors.items():
            require(os.path.samestat(original, private(directory)))
        require((accepting or not os.path.lexists(ack)) and (publishing or not os.path.lexists(target)))
        require(packet(incoming) == files)
        raw = pulse(relay / "authorized.json")
        at = json.loads(raw)["checked_at"]
        # No lease renewal is possible after the operator accepts READY.
        # At that point only, we can read back an exact durable ACK even
        # after the last pulse ages out. Never use that exception for writes.
        require(type(at) is int and max(last, review["issued_at"]) <= at <= clock())
        require(not accepting or (publishing and match is not None and last > 0))
        require(accepting or clock() < at + 15)
        require(raw == wire(schema="enable-owner-window/v1", generation=ticket,
                            review_sha256=sha(files["review.json"]), checked_at=at,
                            expires_at=review["expires_at"]))
        association()
        checked = clock()
        require(at <= checked and (accepting or checked < at + 15))
        last = at

    current()
    root = home / ".bmb-enable-records"
    root.mkdir(mode=0o700, exist_ok=True)
    private(root)
    work = root / ticket
    require(not os.path.lexists(work))
    scripts = {name: download(name) for name in CODE}
    current()
    work.mkdir(mode=0o700)  # Never reuse a prior or interrupted attempt.
    private(work)
    sync(root)
    for name, value in (files | scripts).items():
        save(work / name, value)
    current()
    require(all(sha(read(work / n, 65536)) == pin for n, pin in CODE.items()))
    run_owner(work, current)
    current()
    result = receipt(work, files, ticket)
    expected = wire(schema="enable-owner-delivered/v1", generation=ticket,
                    review_sha256=sha(files["review.json"]), receipt_sha256=sha(result))
    target.mkdir(mode=0o700)
    original_target = private(target)
    sync(outgoing)
    # The relay waits for an atomic marker, then independently revalidates
    # the release, sender and exact bytes before accepting the receipt.
    save(target / RECEIPT, result)
    marker = target / ".pending"
    save(marker, sha(result).encode("ascii"))
    current(publishing=True)
    require(os.path.samestat(original_target, private(target))
            and set(os.listdir(target)) == {".pending", RECEIPT}
            and read(marker) == sha(result).encode("ascii")
            and read(target / RECEIPT) == result == receipt(work, files, ticket))
    current(publishing=True)
    os.link(marker, target / "READY", follow_symlinks=False)
    sync(target)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if match is not None:
            current(publishing=True, accepting=True)
        require(os.path.samestat(anchors[relay], private(relay))
                and os.path.samestat(anchors[replies], private(replies)))
        if os.path.lexists(ack):
            require(read(ack) == expected)
            if match is not None:
                current(publishing=True, accepting=True)
            clock()
            require(time.monotonic() < deadline)
            print("BMB acknowledged the receipt. Keep the freeze until all five workers are verified.")
            return
        time.sleep(0.5)
    require(False)


def main():
    try:
        require(sys.version_info >= (3, 11) and os.name == "posix" and sys.flags.isolated
                and sys.flags.no_site and sys.dont_write_bytecode and sys.stdin.isatty()
                and sys.stdout.isatty() and os.getuid() == os.geteuid() != 0)
        foreground()
        home = Path.home()
        st = home.lstat()
        require(home.is_absolute() and home.resolve(strict=True) == home
                and st.st_uid == os.geteuid() and stat.S_ISDIR(st.st_mode)
                and not st.st_mode & 0o022)
        if not os.path.lexists(home / ".bmb-enable-handoff"):
            print("No Enable window staged here. Wait for the BMB operator. No change requested.")
            return 2
        handoff(home)
        return 0
    except (Exception, KeyboardInterrupt, SystemExit):
        print("STOP. Window or confirmation incomplete. Keep all holds and local records. "
              "Do not rerun. Contact both operators.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
