"""BMB-supervised initial Enable cut; no cloud, service or default authority.

An owner decision names one independently authenticated executor; bytes alone
never confer authority. Prepare closes only new assignments; original jobs
must finish on the old worker. Complete is a separate, supervised operation.
Never retry an uncertain change: reconcile the ticket and external lease.
"""

from contextlib import contextmanager
import hashlib
import json
import time
from types import SimpleNamespace

from bmb_eval import enable_arrivals, enable_lanes as lanes, enable_once, enable_pool_config as pool
from bmb_eval import enable_shared as e, scorer_drain as cut, sealed_launcher as vm
from deploy.confidential.enable import approve as kit, once
from tools import enable_deferred as deferred, enable_handoff as handoff

_PREFIX = "enable_cutover:v1:"
_STOP = "Enable cutover unconfirmed. Preserve the drain and reconcile before any further action."
_require = deferred._require


def _decision(raw, change, remaining):
    event = once.parse(raw)
    _require((event["source"], event["digest"], event["provenance_sha256"]) ==
             (handoff.SOURCE, handoff.DIGEST, handoff.PROOF))
    _require((event["project"], event["provider"], event["v7_package_sha256"]) ==
             (kit.PROJECT, kit.POOL + "/providers/attestation", kit.V7))
    _require((event["node"], event["task"], event["from_digest"]) == (e.NODE, e.TASK, e.DIGEST))
    _require(event["intake"] == "standard-drain" and event["slots"] == 5)
    _require(all(callable(f) for f in (change.reserve, change.current, change.retired,
                                       change.frozen_plan, change.review, change.bind)))
    wall, tick = time.time(), time.monotonic()
    previous, prior_age = wall, 0

    def clock():
        nonlocal previous, prior_age
        now, age = time.time(), time.monotonic() - tick
        _require(event["issued_at"] <= previous <= now < event["expires_at"] - remaining
                 and prior_age <= age < 30 and abs(now - wall - age) < 3)
        previous, prior_age = now, age
        return now

    def guard(binding):
        clock()
        _require(change.current(raw, binding) is True)
        clock()

    return event, _PREFIX + event["nonce"], clock, guard


def _value(db, key):
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return lanes._loads(row[0]) if row else None


def _legacy(db, now, *, retired=False):
    """Pin the old launch and approvals, not the changing traffic or heartbeat."""
    _require(not cut._pool_history(db))
    _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (cut.GENERATION + e.NODE,)).fetchone())
    # No other handoff's dispatch barrier or client journal may be adopted.
    _require(not db.execute(
        "SELECT 1 FROM sqlite_master WHERE name=? COLLATE NOCASE "
        "OR lower(name) GLOB ? OR lower(name) GLOB ?",
        (cut.HANDOFF_BARRIER, enable_arrivals._NAME + "*", enable_arrivals._CARRIED + "*"),
    ).fetchone())
    tasks, nodes = [e.TASK], [e.NODE]
    cut._scope(db, tasks, nodes)
    cut._binding(db, tasks, nodes)
    cut._pool_obligations(db)
    active, _ = cut._claims(db, tasks, nodes)
    origin, prior = cut._pool_origin(db)
    _require(prior is None)
    sealed = _value(db, "confidential")
    _require(type(sealed) is dict and sealed and vm._enable_idle_exit_s() == 2700)
    record = _value(db, enable_once.LAUNCH)
    seen, blocked = db.execute("SELECT last_seen,blocked FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    _require(blocked in (None, json.dumps({"why": None, "tasks": {}})))
    _require(record["at"] <= now and (seen is None or 0 <= seen <= now))
    if retired or "removed" in record:
        removed = record.pop("removed")
        _require(not active and removed <= now and (seen is None or seen <= removed))
    place = record["place"]
    _require(type(place) is int and 0 <= place < len(vm.PLACES))
    zone, model = vm.PLACES[place]
    target = vm._target(record["enable_target"])
    _require(target and target["enable_target"]["zone"] == zone)
    _require(record["shared_enable_v6"] is True and record == dict(
        at=record["at"], digest=e.DIGEST, name=vm.instance_name(e.NODE), zone=zone,
        place=place, model=model, shared_enable_v6=True, pilot_project=e.PROJECT, **target,
    ))
    return origin, sealed


def _binding(db, raw, now, *, retired=False):
    return _bound(raw, _legacy(db, now, retired=retired))


def _bound(raw, predecessor):
    return cut._digest([hashlib.sha256(raw).hexdigest(), *predecessor])


def _unused(db):
    _require(not db.execute(
        "SELECT 1 FROM settings WHERE key IN (?,?) OR key GLOB ? OR key GLOB ? OR key GLOB ?",
        (cut.NODE + e.NODE, cut.TASK + e.TASK, _PREFIX + "*",
         cut.HANDOFF_PIN + "*", cut.HANDOFF + "*"),
    ).fetchone())


def _stamp(db, ticket, binding, started):
    _require(type(ticket) is str and cut._valid_ticket(ticket) and int(ticket, 16))
    _require(_value(db, cut.NODE + e.NODE) == _value(db, cut.TASK + e.TASK) == ticket)
    record = _value(db, cut.CUT + ticket)
    _require(record["tasks"] == [e.TASK] and record["nodes"] == [e.NODE] and "new_intake" not in record)
    return [ticket, binding, started, cut._digest(record)]


def prepare(store, raw, *, change, guard_snapshot=None):
    """Reserve one change BEFORE stopping new claims. Return the drain ticket.

    reserve must independently authenticate the decision and exclusive owner
    executor, reserve capacity and a single durable use, and check the drain
    budget. current is a local, nonblocking revocation check under the lock.
    guard_snapshot is only for the local supervisor. No remote calls or
    lock acquisition: verify its marker on the same database snapshot.
    """
    try:
        _, key, clock, guard = _decision(raw, change, 3 * 3600)

        def confirm(db, binding):
            if guard_snapshot is not None:
                _require(guard_snapshot(db, raw, binding) is True)

        def snapshot(db):
            _unused(db)
            binding = _binding(db, raw, clock())
            confirm(db, binding)
            return binding

        with store._conn() as db:
            db.execute("BEGIN")
            try:
                binding = snapshot(db)
            finally:
                db.execute("ROLLBACK")
        _require(change.reserve(raw, binding) is True)
        guard(binding)

        @contextmanager
        def transaction():
            with cut._request_lock(store, e.NODE, exclusive=True), store.tx() as db:
                _require(snapshot(db) == binding)
                guard(binding)
                yield db
                ticket = _value(db, cut.NODE + e.NODE)
                stamp = _stamp(db, ticket, binding, clock())
                # Neither an ordinary release nor a generic arm may consume
                # this drain, even if one of the two guard records is lost.
                for marker in (key, cut.HANDOFF_PIN + ticket, cut.HANDOFF + ticket):
                    _require(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                                        (marker, json.dumps(stamp))).rowcount == 1)
                    _require(_value(db, marker) == stamp)
                guard(binding)
                confirm(db, binding)

        return cut.prepare_enable_pool(SimpleNamespace(state=store.state, tx=transaction))
    except Exception:
        raise ValueError(_STOP) from None


def complete(store, raw, ticket, *, change, authority, transport, inbox, outbox):
    """After the original receipts and retirement, arm and watch the five lanes.

    retired independently checks the legacy final save, ledger, receipts and
    actual worker retirement. review and bind then approve this exact fresh
    plan. None of those external operations runs under a Hub lock.
    """
    try:
        event, key, clock, guard = _decision(raw, change, 3600 + deferred._DELIVERY_MARGIN)
        _require(type(ticket) is str and cut._valid_ticket(ticket) and int(ticket, 16))
        pin, progress = cut.HANDOFF_PIN + ticket, cut.HANDOFF + ticket

        @contextmanager
        def locked():
            with (cut.placement_lock(store, e.NODE),
                  cut._request_lock(store, e.NODE, exclusive=True), store.tx() as db):
                stamp = _value(db, key)
                now = clock()
                _require(type(stamp) is list and type(stamp[2]) in (int, float)
                         and event["issued_at"] <= stamp[2] <= now)
                binding = _binding(db, raw, now, retired=True)
                _require(stamp == _stamp(db, ticket, binding, stamp[2]) == _value(db, pin))
                guard(binding)
                yield db, binding, stamp
                guard(binding)

        def admit(review):
            # Persist the one-use transition before invoking any external
            # reviewer. An early call while still draining cannot consume it.
            with locked() as (db, binding, stamp):
                cut.drained(db, ticket)
                checking = ["reviewing", cut._digest(stamp)]
                _require(db.execute("UPDATE settings SET value=? WHERE key=? AND value=?",
                                    (json.dumps(checking), progress, json.dumps(stamp))).rowcount == 1)
                _require(_value(db, progress) == checking)

            _require(change.retired(raw, binding, ticket) is True)
            guard(binding)
            config = change.frozen_plan(raw, binding, ticket)
            _require(type(config) is str and len(config) <= 1024)
            doc = lanes._loads(config)
            _require(pool.canonical(doc) == config and doc["generation"] == ticket
                     and doc["source"] == handoff.SOURCE and doc["digest"] == handoff.DIGEST
                     and doc["slots"] == 5 and "parent_sha256" not in doc)
            proof = cut.enable_pool_fingerprint(store, ticket, doc)
            guard(binding)
            proposal = SimpleNamespace(ticket=ticket, binding=binding, config=config, guard=lambda: guard(binding))
            request = review(proposal, proof)
            _require(request.ticket == ticket and request.config == config and request.fingerprint == proof)
            with locked() as (db, current, saved):
                _require(current == binding and saved == stamp)
                for marker, expected in ((progress, checking), (pin, stamp)):
                    _require(db.execute("DELETE FROM settings WHERE key=? AND value=?",
                                        (marker, json.dumps(expected))).rowcount == 1)
                handoff._arm_tx(db, request)
            return request

        return deferred._exchange(store, raw, event=event, admit=admit, change=change, authority=authority,
                                  transport=transport, inbox=inbox, outbox=outbox)
    except Exception:
        raise ValueError(_STOP) from None
