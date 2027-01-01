"""Private operator library: stop *new scorer claims*, not agent submissions.

No HTTP switch, timer, deployment, receipt synthesis or automatic release. The
operator supplies an exact closed routing component and an independent verifier
of retirement, committed results and approved replacement readiness. The Hub
cannot decide any of those by inspecting an empty queue or a stale heartbeat.
"""

import contextlib
import functools
import hashlib
import json
import secrets
import sqlite3
import time
from typing import NamedTuple

from . import enable_arrivals, enable_pool_config, enable_shared as e

TASK = "scoring_cut:task:"
NODE = "scoring_cut:node:"
CUT = "scoring_cut:id:"
GENERATION = "scoring_cut:generation:"
HEADER = "X-BMB-Scorer-Generation"
UPLOAD = "scoring_cut:enable_upload"
NOTIFIED = "scoring_cut:enable_upload_notified"
POOL = enable_pool_config.SETTING
HANDOFF = "enable_handoff:v1:"
HANDOFF_PIN = "enable_handoff_pin:v1:"
HANDOFF_BARRIER = "enable_handoff_pending_v1"
RENEWAL = "enable_pool_ready:v1:"
WINDOW = "enable_pool_window:v1:"
WINDOW_S = 1200

# A generation identifies a release, not a specific dispatch. Once Enable has
# switched, neither an empty inventory nor a stale heartbeat proves the first
# worker stopped. Preserve the assignment for its original result, or explicit
# reconciliation. SQL literals below come only from fixed module constants.
_SWITCHED = f"EXISTS (SELECT 1 FROM settings WHERE key='{GENERATION}{e.NODE}')"
_POOLED = f"EXISTS ({enable_pool_config.PRESENT_SQL})"
# Both ordinary and filtered/sibling claims use this predicate in their
# assignment transaction. An installed pool has its own fenced handler;
# even a corrupt marker must not send work back to the generic route.
CAN_CLAIM = f"""NOT EXISTS (SELECT 1 FROM settings g
    WHERE g.key IN ('scoring_cut:task:' || s.task, 'scoring_cut:node:' || t.node_id))
    AND NOT ((s.task = '{e.TASK}' OR t.node_id = '{e.NODE}') AND {_POOLED})
    AND (s.task <> '{e.TASK}' OR NOT {_SWITCHED} OR
         (t.node_id = '{e.NODE}' AND s.node_id IS NULL AND s.assigned IS NULL))"""
CAN_RECOVER = f"""NOT EXISTS (SELECT 1 FROM settings g
    WHERE g.key IN ('scoring_cut:task:' || submissions.task,
                    'scoring_cut:node:' || submissions.node_id))
    AND NOT (submissions.task = '{e.TASK}' AND {_SWITCHED})
    AND NOT ((submissions.task = '{e.TASK}' OR submissions.node_id IS '{e.NODE}') AND {_POOLED})"""


def _require(condition):
    if not condition:
        raise ValueError(
            "Scorer handoff blocked; reconcile original claims, approvals and bindings."
        )


@contextlib.contextmanager
def _request_lock(store, node, *, exclusive):
    """An old request in flight blocks the switch, not the scoring response."""
    import fcntl

    suffix = hashlib.sha256(node.encode()).hexdigest()
    with (store.state / ("scoring-handler-" + suffix + ".lock")).open("a") as fp:
        try:
            fcntl.flock(fp, (fcntl.LOCK_EX | fcntl.LOCK_NB) if exclusive else fcntl.LOCK_SH)
        except BlockingIOError:
            raise ValueError("Scorer requests still in flight.") from None
        yield


def generation(store, node):
    row = store.q("SELECT value FROM settings WHERE key=?", (GENERATION + node,), one=True)
    if not row:
        return None
    value = json.loads(row[0])
    _require(
        isinstance(value, str)
        and len(value) == 32
        and all(ch in "0123456789abcdef" for ch in value)
    )
    return value


def generation_options(store, node):
    value = generation(store, node)
    return {"scorer_generation": value} if value is not None else {}


def _no_transfer(db):
    _require(
        not db.execute("SELECT 1 FROM settings WHERE key IN (?,?)", (UPLOAD, NOTIFIED)).fetchone()
    )


def reconnect_held(store):
    return bool(
        store.q(
            f"SELECT 1 WHERE {_POOLED} OR EXISTS (SELECT 1 FROM settings WHERE key IN (?,?,?,?,?))",
            (GENERATION + e.NODE, NODE + e.NODE, TASK + e.TASK, UPLOAD, NOTIFIED),
            one=True,
        )
    )


def _before_switch(db):
    # Presence alone matters. A corrupted or null marker is not an open window.
    _require(
        not _pool_history(db)
        and not db.execute(
            "SELECT 1 FROM settings WHERE key IN (?,?,?)",
            (GENERATION + e.NODE, NODE + e.NODE, TASK + e.TASK),
        ).fetchone()
    )
    from . import enable_once

    _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (enable_once.LEASE,)).fetchone())
    _require(
        not db.execute(
            "SELECT 1 FROM submissions WHERE (task=? OR node_id=?) AND "
            "(status='assigned' OR (status='queued' AND (assigned IS NOT NULL OR node_id IS NOT NULL)))",
            (e.TASK, e.NODE),
        ).fetchone()
    )
    launch = db.execute("SELECT value FROM settings WHERE key=?", (enable_once.LAUNCH,)).fetchone()
    if launch:
        record = json.loads(launch[0])
        _require(
            isinstance(record, dict)
            and type(record.get("at")) in (float, int)
            and type(record.get("removed")) in (float, int)
            and 0 < record["at"] <= record["removed"] < float("inf")
            and not record.get("state")
            and not record.get("cleanup_retry_after")
        )


def _check_v7(db):
    from . import enable_once

    identity = db.execute(
        "SELECT secret_sha256,confidential FROM nodes WHERE id=?", (e.NODE,)
    ).fetchone()
    _require(identity and identity[0])
    mode = db.execute("SELECT value FROM settings WHERE key=?", (e.SETTING,)).fetchone()
    _require(
        mode
        and json.dumps(json.loads(mode[0]), sort_keys=True) == json.dumps(e.INTAKE, sort_keys=True)
    )
    isolation = db.execute(
        "SELECT value FROM settings WHERE key=?", ("sealed_isolation:" + e.NODE,)
    ).fetchone()
    _require(isolation and json.loads(isolation[0]) == e.ISOLATION)
    binding = db.execute(
        "SELECT node_id,task,contract FROM node_tasks WHERE node_id=? OR task=?", (e.NODE, e.TASK)
    ).fetchall()
    _require(len(binding) == 1 and binding[0][:2] == (e.NODE, e.TASK) and binding[0][2])
    schema = json.dumps(json.loads(binding[0][2]), sort_keys=True, separators=(",", ":"))
    _require(hashlib.sha256(schema.encode()).hexdigest() == enable_once.CONTRACT)
    rows = db.execute(
        "SELECT version,files,used_by,task,extra,code,activated FROM enrollments WHERE task=? OR used_by=?",
        (e.TASK, e.NODE),
    ).fetchall()
    _require(
        len(rows) == 1
        and rows[0][0] == 7
        and rows[0][2:5] == (e.NODE, e.TASK, 0)
        and e.reviewed_enrollment([rows[0][:2]])
    )
    launch = db.execute("SELECT value FROM settings WHERE key=?", (enable_once.LAUNCH,)).fetchone()
    return _digest((identity, binding, rows, isolation, mode, launch))


def reserve_reconnect(store, node, code):
    """Repeat upload only, before provider setup. Never open a new access path."""
    with (
        placement_lock(store, e.NODE),
        _request_lock(store, e.NODE, exclusive=True),
        store.tx() as db,
    ):
        _before_switch(db)
        _no_transfer(db)
        _check_v7(db)
        _require(node == e.NODE)
        _require(
            db.execute(
                "SELECT task,used_by,extra FROM enrollments WHERE code=?", (code,)
            ).fetchone()
            == (e.TASK, e.NODE, 0)
        )
        ticket = secrets.token_hex(16)
        db.execute("INSERT INTO settings VALUES (?,?)", (UPLOAD, json.dumps(ticket)))
        return ticket


def record_reconnect(store, pointers, ticket):
    """Write only the dedicated approved pointers, for a reserved transfer."""
    with store.tx() as db:
        _before_switch(db)
        _check_v7(db)
        row = db.execute("SELECT value FROM settings WHERE key=?", (UPLOAD,)).fetchone()
        _require(_valid_ticket(ticket) and row == (json.dumps(ticket),))
        _require(json.dumps(pointers, sort_keys=True) == json.dumps(e.POINTERS, sort_keys=True))
        previous = db.execute("SELECT value FROM settings WHERE key=?", (NOTIFIED,)).fetchone()
        if previous:
            _require(previous == row)
            _require(
                db.execute("SELECT confidential FROM nodes WHERE id=?", (e.NODE,)).fetchone()
                == (json.dumps(pointers, sort_keys=True),)
            )
            return
        _require(
            db.execute(
                "UPDATE nodes SET confidential=? WHERE id=?",
                (json.dumps(pointers, sort_keys=True), e.NODE),
            ).rowcount
            == 1
        )
        db.execute("INSERT INTO settings VALUES (?,?)", (NOTIFIED, row[0]))


def _valid_ticket(ticket):
    return (
        isinstance(ticket, str)
        and len(ticket) == 32
        and all(c in "0123456789abcdef" for c in ticket)
    )


def handoff_barrier(ticket, manifest_sha256):
    """Persistent across crashes. Only this task's assignments are paused."""
    _require(_valid_ticket(ticket) and type(manifest_sha256) is str
             and len(manifest_sha256) == 64
             and all(c in "0123456789abcdef" for c in manifest_sha256))
    return (f"CREATE TRIGGER {HANDOFF_BARRIER} BEFORE UPDATE OF status ON submissions "
            f"/* {ticket} {manifest_sha256} */ WHEN NEW.status='assigned' AND "
            f"(NEW.task='{e.TASK}' OR NEW.node_id='{e.NODE}') BEGIN SELECT RAISE(IGNORE); END")


def _handoff_state(db, ticket, record, target, *, installing=False):
    """A guided ticket must stay closed until the supervised placement succeeds."""
    row = db.execute("SELECT value FROM settings WHERE key=?", (HANDOFF + ticket,)).fetchone()
    pin = db.execute("SELECT value FROM settings WHERE key=?", (HANDOFF_PIN + ticket,)).fetchone()
    if row is None:
        _require(pin is None and "new_intake" not in record)
        return None
    proof = json.loads(row[0])
    _require(type(proof) is list and len(proof) == 3 and proof[1] == "releasing"
             and all(type(x) is str and len(x) == 64 and x != "0" * 64
                     and all(c in "0123456789abcdef" for c in x) for x in (proof[0], proof[2])))
    manifest = hashlib.sha256(target.encode()).hexdigest()
    _require(pin == (json.dumps([proof[0], manifest]),))
    if installing:
        sql = handoff_barrier(ticket, manifest)
        _require(db.execute("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                            (HANDOFF_BARRIER,)).fetchone() == (sql,))
    return row


def reconcile_reconnect(store, ticket, *, verify_closed):
    """Operator only. No auto-close on a worker message, HTTP 200 or timeout.

    The independent verifier must bind the exact attempt to a checked manifest,
    provider journal, Hub confirmation and exclusive end of all uploader work.
    An abandoned or uncertain transfer requires separate operator reconciliation.
    """

    def state(db):
        _before_switch(db)
        binding = _check_v7(db)
        _require(_valid_ticket(ticket))
        for key in (UPLOAD, NOTIFIED):
            _require(
                db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
                == (json.dumps(ticket),)
            )
        _require(
            db.execute("SELECT confidential FROM nodes WHERE id=?", (e.NODE,)).fetchone()
            == (json.dumps(e.POINTERS, sort_keys=True),)
        )
        return _digest((ticket, binding))

    with (
        placement_lock(store, e.NODE),
        _request_lock(store, e.NODE, exclusive=True),
        store.tx() as db,
    ):
        proof = state(db)
    _require(verify_closed(ticket, proof) is True)
    with (
        placement_lock(store, e.NODE),
        _request_lock(store, e.NODE, exclusive=True),
        store.tx() as db,
    ):
        _require(state(db) == proof)
        _require(
            db.execute(
                "DELETE FROM settings WHERE key IN (?,?) AND value=?",
                (UPLOAD, NOTIFIED, json.dumps(ticket)),
            ).rowcount
            == 2
        )


def current_worker(store, *, claim=False):
    """Fence late traffic. Generation is not a credential or attestation.

    Never auto-learn it on an existing worker. Agent APIs are not affected.
    """

    def decorate(fn):
        @functools.wraps(fn)
        def checked(handler, *args, **kwargs):
            node = store.node(handler._bearer())
            if not node:
                return handler._err(401, "unauthorized", "Missing or invalid node secret.")
            with _request_lock(store, node, exclusive=False):
                try:
                    expected = generation(store, node)
                except (TypeError, ValueError, RecursionError):
                    return handler._err(409, "stale_generation", "Check the worker generation.")
                supplied = handler.headers.get_all(HEADER, [])
                if supplied != ([] if expected is None else [expected]) or (
                    node == e.NODE and expected is None and enable_pool_config.active(store)
                ):
                    return handler._err(409, "stale_generation", "Check the worker generation.")
                if claim and node == e.NODE and expected is not None:
                    # A late poll must not issue work between the operator's
                    # last placement check and launch. Results stay available.
                    with placement_lock(store, node, poll=True) as ready:
                        if not ready:
                            if enable_pool_config.active(store):
                                # A locked placement cannot observe all sibling
                                # assignments. Do not assert an idle pool.
                                return handler._err(
                                    503, "placement_busy", "Retry the original poll."
                                )
                            return handler._send(204)
                        return fn(handler, *args, **kwargs)
                return fn(handler, *args, **kwargs)

        return checked

    return decorate


@contextlib.contextmanager
def placement_lock(store, node, *, poll=False):
    """Exclude placement and transitions from each other and switched Enable polls."""
    import fcntl

    name = "scoring-cut-" + hashlib.sha256(node.encode()).hexdigest() + ".lock"
    with (store.state / name).open("a") as fp:
        try:
            fcntl.flock(fp, fcntl.LOCK_NB | (fcntl.LOCK_SH if poll else fcntl.LOCK_EX))
        except BlockingIOError:
            if poll:
                yield False
                return
            raise ValueError("Scorer placement or transition already in progress.") from None
        yield True


def is_held(store, node):
    return bool(
        store.q(
            "SELECT 1 FROM settings WHERE key=? OR key IN "
            "(SELECT ? || task FROM node_tasks WHERE node_id=?) LIMIT 1",
            (NODE + node, TASK, node),
            one=True,
        )
    )


def placement_blocked(store, node):
    """A replacement VM can restore pending jobs even without a new /next.

    Leave the existing worker free to report. An operator must reconcile
    uncertain work before a new worker can safely take over its state.
    """
    if is_held(store, node) or (
        node == e.NODE
        and store.q("SELECT 1 FROM settings WHERE key IN (?,?)", (UPLOAD, NOTIFIED), one=True)
    ):
        return True
    return node == e.NODE and bool(
        store.q(
            "SELECT 1 FROM submissions WHERE task=? AND "
            "(status='assigned' OR (status='queued' AND "
            "(assigned IS NOT NULL OR node_id IS NOT NULL))) "
            "AND EXISTS (SELECT 1 FROM settings WHERE key=?) LIMIT 1",
            (e.TASK, GENERATION + node),
            one=True,
        )
    )


def _scope(db, tasks, nodes):
    edges = db.execute(
        "SELECT task,node_id FROM node_tasks WHERE "
        "task IN (SELECT value FROM json_each(?)) OR "
        "node_id IN (SELECT value FROM json_each(?)) ORDER BY task,node_id",
        (json.dumps(tasks), json.dumps(nodes)),
    ).fetchall()
    _require(sorted({a for a, _ in edges}) == tasks and sorted({b for _, b in edges}) == nodes)
    _require(
        db.execute(
            "SELECT COUNT(*) FROM nodes WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(nodes),),
        ).fetchone()[0]
        == len(nodes)
    )
    if e.NODE in nodes or e.TASK in tasks:
        from . import enable_once

        _no_transfer(db)
        _require(edges == [(e.TASK, e.NODE)])
        _require(
            not db.execute("SELECT 1 FROM settings WHERE key=?", (enable_once.LEASE,)).fetchone()
        )
    return [list(row) for row in edges]


def _claims(db, tasks, nodes, *, arrivals=None):
    rows = db.execute(
        "SELECT id,status,assigned,node_id,task,manifest_id,agent,split,kind,group_id,created,result IS NOT NULL "
        "FROM submissions WHERE (task IN (SELECT value FROM json_each(?)) OR "
        "node_id IN (SELECT value FROM json_each(?))) AND status <> 'done' ORDER BY id",
        (json.dumps(tasks), json.dumps(nodes)),
    ).fetchall()
    active, parked = [], []
    for sid, status, stamp, owner, task, mid, agent, split, kind, gid, created, has_result in rows:
        _require(not has_result and task in tasks)
        if task == e.TASK and status in ("registered", "cancelled"):
            # Final candidates are registered, not evaluated on validation.
            # Never turn cancelled work into a new submission during handoff.
            _require(split == "validation" and stamp is None and owner is None)
            if arrivals is not None and arrivals.get(sid) == "registered":
                _require(status == "registered")
                continue  # separately pinned in the approved intake journal
            parked.append(_digest([sid, status, task, mid, agent, split, kind, gid, created]))
        elif status in ("queued", "uploading", "uploading_final"):
            # A previously assigned job isn't evidence it was never run.
            _require(stamp is None and owner is None)
        else:
            _require(status == "assigned" and stamp is not None and owner in nodes)
            active.append([sid, stamp, owner, task, mid, agent, split, kind, gid, created])
    return active, parked


def _done(db, tasks, wanted):
    past, receipts = hashlib.sha256(), {}
    for row in db.execute(
        "SELECT id,assigned,node_id,task,manifest_id,agent,split,kind,group_id,created,result "
        "FROM submissions WHERE task IN (SELECT value FROM json_each(?)) "
        "AND status='done' ORDER BY id",
        (json.dumps(tasks),),
    ):
        key = _digest(row[:-1])
        if key in wanted:
            _require(row[-1] is not None)
            receipts[key] = _digest(row[-1])
        else:
            past.update(_digest(row).encode())
    return past.hexdigest(), sorted(receipts.items())


def _queued(db, tasks):
    return {
        _digest(row)
        for row in db.execute(
            "SELECT id,task,manifest_id,agent,split,kind,group_id,created FROM submissions "
            "WHERE task IN (SELECT value FROM json_each(?)) AND status='queued'",
            (json.dumps(tasks),),
        )
    }


def _keys(tasks, nodes):
    return [TASK + t for t in tasks] + [NODE + n for n in nodes]


def begin(store, *, tasks, nodes):
    """Atomic boundary with /next. Already authorized handouts must drain."""
    return _begin(store, tasks, nodes, pool=False)


def prepare_enable_pool(store):
    """Operator only. Drain the original enrollment, without changing its approvals."""
    return _begin(store, [e.TASK], [e.NODE], pool=True)


def _begin(store, tasks, nodes, *, pool, _proposed=None):
    # The operator can preview a fresh, locally generated initial cut in a
    # rolled-back transaction. Re-run ALL checks for its real transaction.
    if _proposed is not None:
        _require(pool and tasks == [e.TASK] and nodes == [e.NODE]
                 and type(_proposed) is str and _valid_ticket(_proposed) and int(_proposed, 16))
    for seq in (tasks, nodes):
        _require(
            isinstance(seq, (tuple, list))
            and seq
            and all(isinstance(s, str) and s for s in seq)
            and len(set(seq)) == len(seq)
        )
    tasks, nodes = sorted(tasks), sorted(nodes)
    with contextlib.ExitStack() as locks:
        for node in nodes:
            locks.enter_context(placement_lock(store, node))
        with store.tx() as db:
            edges = _scope(db, tasks, nodes)
            original, parked = _claims(db, tasks, nodes)
            _require(all([r[3], r[2]] in edges for r in original))
            ticket = secrets.token_hex(16) if _proposed is None else _proposed
            for key in _keys(tasks, nodes):
                _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone())
                _require(
                    db.execute(
                        "INSERT INTO settings VALUES (?,?)", (key, json.dumps(ticket))
                    ).rowcount
                    == 1
                )
            # Do not persist agent or submission details in general settings.
            record = {
                "tasks": tasks,
                "nodes": nodes,
                "edges": edges,
                "prior": _done(db, tasks, set())[0],
                "waiting": sorted(_queued(db, tasks)),
                "parked": parked,
                "original": [_digest(r) for r in original],
            }
            if pool or (e.NODE in nodes and _pool_history(db)):
                # An installed pool may drain again, never fall back to a
                # generation-only release. Pins survive the operator round trip.
                _binding(db, tasks, nodes)
                origin, previous = _pool_origin(db)
                if pool:
                    _require(previous is None or previous["slots"] == 5)
                    _pool_obligations(db)
                record["pool_origin"] = origin
            if _proposed is not None:
                _require(previous is None and not original and not record["waiting"])
                enable_arrivals.install(db, ticket)
                record["new_intake"] = enable_arrivals.policy(ticket)
            _require(
                db.execute(
                    "INSERT INTO settings VALUES (?,?)", (CUT + ticket, json.dumps(record))
                ).rowcount
                == 1
            )
    return ticket


def _digest(row):
    return hashlib.sha256(json.dumps(row, separators=(",", ":")).encode()).hexdigest()


def _binding(db, tasks, nodes, *, next_ticket=None):
    """Bind the verifier to current approvals; never put raw configuration in the ticket."""
    snapshot = []
    for node in nodes:
        ident = db.execute(
            "SELECT secret_sha256,name,created,confidential,accepting,blocked,status "
            "FROM nodes WHERE id=?",
            (node,),
        ).fetchone()
        _require(ident)
        status = json.loads(ident[6] or "{}")
        _require(isinstance(status, dict) and not status.get("refused"))
        snapshot.append(_digest(ident))
        contracts = db.execute(
            "SELECT task,contract FROM node_tasks WHERE node_id=? ORDER BY task", (node,)
        ).fetchall()
        snapshot.append(_digest(contracts))
        for task, contract in contracts:
            files = db.execute(
                "SELECT version,files,extra,activated,code,created FROM enrollments "
                "WHERE task=? AND used_by=? ORDER BY version,code",
                (task, node),
            ).fetchall()
            snapshot.append(_digest(files))
        for name in ("sealed_launch:" + node, "sealed_isolation:" + node, GENERATION + node):
            row = db.execute("SELECT value FROM settings WHERE key=?", (name,)).fetchone()
            if next_ticket is not None and name == GENERATION + e.NODE:
                row = (json.dumps(next_ticket),)
            snapshot.append(_digest([name, row]))
            if row and name.startswith("sealed_launch:"):
                launch = json.loads(row[0])
                _require(
                    isinstance(launch, dict)
                    and launch.get("state") != "launching"
                    and not launch.get("cleanup_retry_after")
                )
    for key, value in db.execute(
        "SELECT key,value FROM settings WHERE key GLOB 'confidential*' "
        "OR key GLOB 'sealed_pilot*' OR key='sealed_network' ORDER BY key"
    ):
        snapshot.append(_digest([key, value]))
    if e.NODE in nodes:

        def setting(key):
            row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            return json.loads(row[0]) if row else None

        _require(tasks == [e.TASK] and nodes == [e.NODE])
        from . import enable_once

        for key, expected in (
            (e.SETTING, e.ACTIVE),
            (e.HISTORY, e.INTAKE),
            ("sealed_isolation:" + e.NODE, e.ISOLATION),
            ("sealed_network", enable_once.NETWORK),
        ):
            _require(
                json.dumps(setting(key), sort_keys=True) == json.dumps(expected, sort_keys=True)
            )
        _require(json.loads(ident[3] or "null") == e.POINTERS)
        _require(
            db.execute("SELECT COUNT(*) FROM enrollments WHERE used_by=?", (e.NODE,)).fetchone()
            == (1,)
        )
        blocked = json.loads(ident[5] or "{}")
        _require(
            isinstance(blocked, dict)
            and ident[4] == 1
            and not blocked.get("tasks")
            and not blocked.get("why")
        )
        _require(len(files) == 1 and files[0][0] == 7 and files[0][2] == 0)
        _require(e.reviewed_enrollment([files[0][:2]]))
        contract = json.dumps(
            json.loads(contracts[0][1] or "null"), sort_keys=True, separators=(",", ":")
        )
        _require(hashlib.sha256(contract.encode()).hexdigest() == enable_once.CONTRACT)
    return snapshot


def drained(db, ticket):
    """Within the writer transaction, reconcile each previously owned result."""
    row = db.execute("SELECT value FROM settings WHERE key=?", (CUT + ticket,)).fetchone()
    _require(row)
    record = json.loads(row[0])
    tasks, nodes = record["tasks"], record["nodes"]
    _require(record["edges"] == _scope(db, tasks, nodes))
    for key in _keys(tasks, nodes):
        _require(
            db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            == (json.dumps(ticket),)
        )
    incoming = _arrivals(db, ticket, record)
    active, parked = _claims(db, tasks, nodes, arrivals=incoming)
    _require(not active)
    # Clients may register new candidates during a drain. Every previously
    # parked row must remain unchanged, including during the verifier call.
    if e.TASK in tasks:
        _require("parked" in record and set(record["parked"]).issubset(parked))
    prior, receipts = _done(db, tasks, set(record["original"]))
    _require(prior == record["prior"] and len(receipts) == len(record["original"]))
    _require(set(record["waiting"]).issubset(_queued(db, tasks)))
    return _digest([ticket, record, receipts, parked, _binding(db, tasks, nodes)])


def _enable_validation(body, sid, mid):
    """Validate the v7 wire receipt, not the private prediction or score.

    Errors can precede model download and carry only a run id and public
    error. Successes have the full binding and only the two validation metrics.
    """
    from .errors import ERRORS, PREDICTION_REASONS

    if not isinstance(body, dict) or body.get("run_id") != sid:
        return False
    binding = dict(task=e.TASK, split="validation", contract_version=7, bundle_sha256=mid)
    if any(
        k in body and (type(body[k]) is not type(v) or body[k] != v) for k, v in binding.items()
    ):
        return False
    common = {"run_id", "node", "status", "counted", *binding}
    if body.get("node", "sealed") != "sealed":
        return False
    if body.get("status") == "error":
        err = body.get("error")
        if not isinstance(err, dict):
            return False
        if "detail" in err:
            detail = err["detail"]
            # Same public names and reasons as the v7 validation gate.
            columns = (
                "*",
                "cell_key",
                "field_key",
                "he_rgb",
                "x_px",
                "y_px",
                "panel_id",
                "expression",
            )
            if not (
                err.get("code") == "predictions_invalid"
                and isinstance(detail, dict)
                and detail.keys() == {"column", "reason"}
                and detail["column"] in columns
                and isinstance(detail["reason"], str)
                and detail["reason"] in PREDICTION_REASONS
            ):
                return False
        return (
            type(body.get("counted", True)) is bool
            and body.keys() <= common | {"error"}
            and isinstance(err.get("code"), str)
            and err["code"] in ERRORS
            and err["code"]
            not in ("no_test_split", "final_hardware_missing", "final_quota_exceeded")
            and err.get("message") == ERRORS[err["code"]][0]
            and (body.get("counted", True) or err["code"] == "infra_error")
            and err.keys() <= {"code", "message", "detail"}
        )
    metrics = body.get("metrics")
    if not (
        body.get("status") == "ok"
        and body.get("node") == "sealed"
        and binding.keys() <= body.keys() <= common | {"headline", "metrics", "improved"}
        and body.get("headline") == "cell_rank_r"
        and body.get("counted", True) is True
        and body.get("improved", True) is True
        and isinstance(metrics, dict)
        and metrics.keys() == {"cell_rank_r", "cell_mae"}
    ):
        return False
    rank, mae = metrics["cell_rank_r"], metrics["cell_mae"]
    return (
        (
            rank is None
            or (type(rank) in (int, float) and -1 <= rank <= 1 and rank == round(rank, 3))
        )
        and type(mae) in (int, float)
        and 0 <= mae <= 255
        and mae == round(mae, 3)
    )


def record_result(db, sid, node, body, *, pool_route=None):
    """While draining, only finish the original owner's claim or ACK the identical receipt."""
    row = db.execute(
        "SELECT task,node_id,status,result,assigned,manifest_id,split FROM submissions WHERE id=?",
        (sid,),
    ).fetchone()
    if not row:
        return False
    task, owner, status, result, stamp, mid, split = row
    if pool_route is not None and (task != e.TASK or node != e.NODE):
        return False
    if task == e.TASK:
        if status not in ("assigned", "queued", "done"):
            return False
        switched = db.execute(
            "SELECT 1 FROM settings WHERE key=?", (GENERATION + e.NODE,)
        ).fetchone()
        if _pool_history(db):
            # No stock result, even on a drifted peer binding. Only the
            # lane's own transaction may pair the original handout and ACK.
            if not switched or node != e.NODE or pool_route is None:
                return False
            from . import enable_lanes

            enable_lanes._current(db, pool_route)
            if not db.execute(
                "SELECT 1 FROM enable_lane_claims WHERE sid=? AND generation=? AND lane=? "
                "AND boot=? AND config_sha256=? AND handed=1 AND receipt IS NULL",
                (
                    sid,
                    pool_route.generation,
                    pool_route.lane,
                    pool_route.boot,
                    pool_route.config_sha256,
                ),
            ).fetchone():
                return False
        elif pool_route is not None:
            return False
        if switched:
            if node != e.NODE:
                return False
            if (
                status == "assigned"
                and split == "validation"
                and not _enable_validation(body, sid, mid)
            ):
                return False
        # An unswitched legacy worker can deliver a delayed result after
        # reclaim, but only for work the Hub actually dispatched.
        if status != "done" and stamp is None:
            return False
    protected = db.execute(
        "SELECT 1 FROM settings WHERE key IN (?,?,?)", (NODE + node, TASK + task, GENERATION + node)
    ).fetchone()
    if protected:
        if owner != node:
            return False
        if status == "done":
            return result is not None and json.dumps(
                json.loads(result), sort_keys=True
            ) == json.dumps(body, sort_keys=True)
        if status != "assigned" or result is not None:
            return False
    db.execute(
        "UPDATE submissions SET status='done', node_id=?, result=? "
        "WHERE id=? AND status<>'done' AND result IS NULL",
        (node, json.dumps(body), sid),
    )
    return True


def _pool_history(db):
    """A lost marker with surviving assignments or check-ins is not a legacy Hub."""
    return bool(db.execute(enable_pool_config.PRESENT_SQL).fetchone())


def _settled_polls(db, generation):
    """Preserve even empty generations; never store raw results in history."""
    h = hashlib.sha256()
    for row in db.execute(
        "SELECT c.sid,c.generation,c.lane,c.boot,c.poll,c.config_sha256,c.job_sha256,"
        "s.id,s.task,s.node_id,s.agent,s.manifest_id,s.split,s.kind,s.group_id,s.created,"
        "s.assigned,s.status,s.result,c.handed,c.receipt "
        "FROM enable_lane_claims c LEFT JOIN submissions s ON s.id=c.sid "
        "WHERE c.generation=? ORDER BY c.sid", (generation,)
    ):
        _require(row[-4] == "done" and row[-3] is not None and row[-2] == 1 and row[-1] is not None)
        h.update(_digest(row).encode())
    return h.hexdigest()


def _retired_plans(db):
    from . import enable_lanes

    row = db.execute(
        "SELECT value FROM settings WHERE key=?", (enable_pool_config.HISTORY,)
    ).fetchone()
    if not row:
        return []
    entries = enable_lanes._loads(row[0])
    _require(type(entries) is list and entries)
    for entry in entries:
        _require(type(entry) is dict and entry.keys() == {"plan", "hello", "proof"})
        _require(type(entry["hello"]) is list and len(entry["hello"]) <= 5)
        enable_pool_config.validate(entry["plan"])
        polls = _settled_polls(db, entry["plan"]["generation"])
        _require(entry["proof"] == enable_lanes.digest([entry["plan"], entry["hello"], polls]))
        prior = -1
        for row in entry["hello"]:
            _require(type(row) is list and len(row) == 4)
            lane, fingerprint, stamp, accepting = row
            _require(type(lane) is int and prior < lane < entry["plan"]["slots"]
                     and fingerprint == enable_lanes.digest(entry["plan"])
                     and type(stamp) in (int, float) and 0 <= stamp < float("inf")
                     and type(accepting) is int and accepting == 1)
            prior = lane
    return entries


def _pool_origin(db):
    """Pin the predecessor, including immutable poll history, at the start of a drain."""
    from . import enable_lanes

    gen = db.execute("SELECT value FROM settings WHERE key=?", (GENERATION + e.NODE,)).fetchone()
    if gen:
        _require(_valid_ticket(enable_lanes._loads(gen[0])))
    previous = enable_lanes._config(db)  # Same strict decoder used for worker requests.
    retired = _retired_plans(db)
    if not previous:
        _require(not retired)
        _require(not db.execute("SELECT 1 FROM enable_lane_hello LIMIT 1").fetchone())
    else:
        enable_pool_config.lineage([entry["plan"] for entry in retired] + [previous])
    # Retirement may append a removal time, not erase a known instance or
    # substitute a different launch while the incumbent finishes its work.
    launch = _launch_identity(db, allow_live=True)
    identity = db.execute(
        "SELECT secret_sha256,name,created,confidential FROM nodes WHERE id=?", (e.NODE,)
    ).fetchone()
    enrollment = db.execute(
        "SELECT code,task,version,files,created,activated,extra,used_by "
        "FROM enrollments WHERE task=? OR used_by=?",
        (e.TASK, e.NODE),
    ).fetchall()
    _require(identity and identity[0] and len(enrollment) == 1)
    # A duplicate or non-finite member must not encode a different approval
    # for a decoder using another convention. Do not change legacy parsers.
    for raw in (identity[3], enrollment[0][3]):
        enable_lanes._loads(raw)
    for (raw,) in db.execute(
        "SELECT value FROM settings WHERE key IN (?,?,?,?) "
        "UNION ALL SELECT contract FROM node_tasks WHERE node_id=? "
        "UNION ALL SELECT status FROM nodes WHERE id=? AND status IS NOT NULL "
        "UNION ALL SELECT blocked FROM nodes WHERE id=? AND blocked IS NOT NULL",
        (
            e.SETTING,
            e.HISTORY,
            "sealed_isolation:" + e.NODE,
            "sealed_network",
            e.NODE,
            e.NODE,
            e.NODE,
        ),
    ):
        enable_lanes._loads(raw)
    # Keep the poll-to-job mapping immutable, but let the incumbent finish a
    # handed job. A reservation whose handoff is uncertain needs reconciliation
    # before stopping polls; an empty inventory does not cancel a reservation.
    pins = hashlib.sha256()
    for claim in db.execute(
        "SELECT sid,generation,lane,boot,poll,config_sha256,job_sha256,handed "
        "FROM enable_lane_claims ORDER BY sid"
    ):
        _require(previous and claim[-1] == 1)
        pins.update(_digest(claim).encode())
    if previous:
        _require(
            not db.execute(
                "SELECT 1 FROM submissions s WHERE s.task=? AND s.status='assigned' "
                "AND NOT EXISTS (SELECT 1 FROM enable_lane_claims c WHERE c.sid=s.id "
                "AND c.generation=? AND c.receipt IS NULL)",
                (e.TASK, previous["generation"]),
            ).fetchone()
        )
    fields = [gen, previous, launch, identity, enrollment, pins.hexdigest()]
    if retired:
        fields.append(enable_lanes.digest(retired))
    return _digest(fields), previous


def _pool_target(db, ticket, previous, target):
    candidate = json.loads(target)
    _require(
        enable_pool_config.canonical(candidate) == target and candidate["generation"] == ticket
    )
    _require(
        not db.execute(
            "SELECT 1 FROM settings WHERE key=? AND json_extract(value,'$')=?",
            (GENERATION + e.NODE, ticket),
        ).fetchone()
    )
    history = [entry["plan"] for entry in _retired_plans(db)]
    if previous:
        _require(not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='enable_handoff_pending_v1'"
        ).fetchone())
        if candidate["slots"] == 5:
            _require(renewal_open(db, previous))
            _require(not db.execute("SELECT 1 FROM settings WHERE key IN (?,?)",
                                    (RENEWAL + ticket, WINDOW + ticket)).fetchone())
            _require(db.execute("SELECT lane FROM enable_lane_hello ORDER BY lane").fetchall()
                     == [(i,) for i in range(5)])
        history.append(previous)
    enable_pool_config.lineage(history + [candidate])
    _require(
        not db.execute(
            "SELECT 1 FROM enable_lane_claims WHERE generation=? "
            "OR boot IN (SELECT value FROM json_each(?)) LIMIT 1",
            (ticket, json.dumps(candidate["boots"])),
        ).fetchone()
    )


def _arrivals(db, ticket, record):
    if "new_intake" not in record:
        return None
    _require(record["new_intake"] == enable_arrivals.policy(ticket)
             and record["tasks"] == [e.TASK] and record["nodes"] == [e.NODE]
             and record["waiting"] == [] and record["original"] == [])
    return enable_arrivals.observe(db, ticket)


def renewal_open(db, config):
    """The first pool has a separate guided handoff. Renewal is closed by default."""
    from . import enable_lanes

    if "parent_sha256" not in config:
        return True
    row = db.execute("SELECT value FROM settings WHERE key=?",
                     (RENEWAL + config["generation"],)).fetchone()
    return row == (json.dumps(enable_lanes.digest(config)),)


def _window(db, config):
    row = db.execute("SELECT value FROM settings WHERE key=?",
                     (WINDOW + config["generation"],)).fetchone()
    _require(row)
    window = json.loads(row[0])
    _require(type(window) is dict and set(window) == {"start", "pins", "queue"})
    start = window["start"]
    _require(type(start) is int and start <= time.time() < start + WINDOW_S)
    _require(type(window["queue"]) is list and window["queue"] == sorted(set(window["queue"])))
    return window


def renewal_waiting(db, config):
    """A missing/expired window cannot keep unconfirmed workers alive indefinitely."""
    try:
        _window(db, config)
    except (ValueError, TypeError):
        return False
    return True


def _window_pins(db, config, start, queue):
    return _digest([config, start, queue, _pool_origin(db)[0],
                    _binding(db, [e.TASK], [e.NODE]), _claims(db, [e.TASK], [e.NODE]),
                    _done(db, [e.TASK], set())])


def _renewal_evidence(db, config, *, confirmed=False):
    from . import enable_lanes

    _require("parent_sha256" in config and config["slots"] == 5)
    _require(_pool_origin(db)[1] == config and renewal_open(db, config) is confirmed)
    _scope(db, [e.TASK], [e.NODE])
    _pool_obligations(db)
    _retired_launch(db)
    _require(enable_lanes.reconciled(db) is True)
    _require(not db.execute(
        "SELECT 1 FROM settings WHERE key IN (?,?,?)", (TASK + e.TASK, NODE + e.NODE,
                                                        CUT + config["generation"])).fetchone())
    _require(not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='enable_handoff_pending_v1'"
    ).fetchone())
    _require(not db.execute("SELECT 1 FROM enable_lane_claims WHERE generation=?",
                            (config["generation"],)).fetchone())
    hello = db.execute("SELECT lane,config_sha256,seen,accepting FROM enable_lane_hello "
                       "ORDER BY lane").fetchall()
    _require([row[0] for row in hello] == list(range(5)))
    now = time.time()
    for _, fingerprint, stamp, accepting in hello:
        _require(fingerprint == enable_lanes.digest(config) and accepting == 1
                 and type(stamp) in (int, float) and now - 120 < stamp <= now)
    window = _window(db, config)
    _require(set(window["queue"]).issubset(_queued(db, [e.TASK])))
    _require(window["pins"] == _window_pins(db, config, window["start"], window["queue"]))
    return _digest([window, hello])


class RenewalPoll(NamedTuple):
    """Reduced observation from an independent verifier; never a worker payload."""
    generation: str
    evidence: str
    lane: int
    boot: str
    poll: str
    hello_at: float
    inventory_at: float
    requested_at: float
    returned_at: float
    status: int
    busy_headers: tuple[str, ...]


def _renewal_polls(config, proof, observed, window_start, hello, now):
    """Only a protected post-HELLO work request demonstrates an idle worker can poll."""
    ticket, boots = config["generation"], config["boots"]
    _require(type(observed) is tuple and len(observed) == len(boots) == len(hello) == 5)
    used = {ticket, *boots, "0" * 32}
    for i, (boot, event, stamp) in enumerate(zip(boots, observed, hello, strict=True)):
        _require(type(event) is RenewalPoll and type(event.lane) is int)
        _require(all(type(x) is str for x in event[:2] + event[3:5]))
        _require(event[:4] == (ticket, proof, i, boot))
        _require(_valid_ticket(event.poll) and event.poll not in used)
        used.add(event.poll)
        # In a renewal window activity is deliberately reported even when
        # the queue is empty. A 204/0 would allow premature idle shutdown.
        _require(type(event.status) is int and event.status == 204)
        _require(type(event.busy_headers) is tuple and len(event.busy_headers) == 1
                 and type(event.busy_headers[0]) is str and event.busy_headers == ("1",))
        _require(all(type(x) in (int, float) for x in event[5:9]))
        _require(window_start <= stamp == event.hello_at <= event.requested_at
                 <= event.returned_at <= now)
        _require(stamp <= event.inventory_at <= now and stamp > now - 120
                 and min(event.requested_at, event.inventory_at) > now - 30)


def confirm_enable_renewal(store, config, *, verify_ready, still_authorized, observe_polls):
    """Operator-only release, with no default verifier or network action.

    A live independent authority must confirm five distinct physical workers,
    identity, isolation, receipt settlement, acceptance and continuing approval
    through commit. observe_polls returns five ordered RenewalPoll records
    from the authenticated intake observer, not from HELLOs alone. Never
    synthesize, solicit or replay a poll. still_authorized is the nonblocking
    local lease check; never make remote calls inside the transaction.
    """
    target = enable_pool_config.canonical(config)
    saved = json.loads(target)
    ticket = saved["generation"]
    wall, tick = time.time(), time.monotonic()

    def fresh():
        elapsed = time.monotonic() - tick
        _require(0 <= elapsed < 30 and 0 <= time.time() - wall < 30
                 and abs(time.time() - wall - elapsed) < 3)
        _require(enable_pool_config.canonical(config) == enable_pool_config.canonical(saved) == target)

    _require(all(map(callable, (verify_ready, still_authorized, observe_polls))))
    with store.tx() as db:
        proof = _renewal_evidence(db, saved)
        queued = _queued(db, [e.TASK])
        start = _window(db, saved)["start"]
        hello = tuple(row[0] for row in db.execute("SELECT seen FROM enable_lane_hello ORDER BY lane"))
    fresh()
    _require(verify_ready(ticket, proof, saved) is True)
    fresh()
    observed = observe_polls(ticket, proof, saved)
    fresh()
    _renewal_polls(saved, proof, observed, start, hello, time.time())
    with placement_lock(store, e.NODE), _request_lock(store, e.NODE, exclusive=True), store.tx() as db:
        _require(still_authorized() is True)
        fresh()
        _require(_renewal_evidence(db, saved) == proof)
        waiting = _queued(db, [e.TASK])
        _require(queued.issubset(waiting))
        value = json.dumps(hashlib.sha256(target.encode()).hexdigest())
        _require(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                            (RENEWAL + ticket, value)).rowcount == 1)
        _require(_renewal_evidence(db, saved, confirmed=True) == proof)
        _require(_queued(db, [e.TASK]) == waiting)
        _require(still_authorized() is True)
        fresh()
        _window(db, saved)
        _renewal_polls(saved, proof, observed, start, hello, time.time())


def _pool_proof(db, ticket, record, drained_hash, target):
    """Local evidence only. Retirement and the provider ledger need independent proof."""
    from . import enable_lanes

    _require(record["tasks"] == [e.TASK] and record["nodes"] == [e.NODE])
    origin, previous = _pool_origin(db)
    _require(record.get("pool_origin") == origin)
    if target is None:  # Idle hint for an incumbent only, never a release.
        _require(previous and previous["slots"] == 5 and previous["generation"] != ticket)
    else:
        _pool_target(db, ticket, previous, target)
    _require(enable_lanes.reconciled(db) is True)
    _pool_obligations(db, arrivals=_arrivals(db, ticket, record))
    _retired_launch(db)
    # A heartbeat, including an empty inventory or a pause, invalidates
    # retirement evidence gathered before it. Never treat silence as proof.
    seen = db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    lanes = db.execute(
        "SELECT lane,config_sha256,seen,accepting FROM enable_lane_hello ORDER BY lane"
    ).fetchall()
    # The ordinary node flag means *any* lane is accepting. It cannot clear
    # another lane's refusal, or attest that lane's actual retirement.
    for lane, config_sha, stamp, accepting in lanes:
        _require(
            previous
            and type(lane) is int
            and 0 <= lane < previous["slots"]
            and config_sha == enable_lanes.digest(previous)
            and type(stamp) in (int, float)
            and 0 <= stamp < float("inf")
            and accepting == 1
        )
    return _digest([POOL, drained_hash, target, seen, lanes])


def pool_parked(db):
    """Only a reconciled five-lane drain can leave queued rows for the successor.

    Called within the poll transaction. Silence, pause and empty inventory are
    not drains. Never grant release or provider retirement on this hint.
    """
    from . import enable_lanes

    row = db.execute("SELECT value FROM settings WHERE key=?", (NODE + e.NODE,)).fetchone()
    if not row:
        return False
    try:
        ticket = enable_lanes._loads(row[0])
        _require(_valid_ticket(ticket))
        proof = drained(db, ticket)
        record = enable_lanes._loads(
            db.execute("SELECT value FROM settings WHERE key=?", (CUT + ticket,)).fetchone()[0]
        )
        _pool_proof(db, ticket, record, proof, None)
        return True
    except (ValueError, TypeError, KeyError, IndexError, RecursionError, sqlite3.Error):
        return False


def _pool_obligations(db, *, arrivals=None):
    """Do not strand transfers or reserved work. Keep the original serial obligations."""
    from . import enable_once

    _require(
        not db.execute(
            "SELECT 1 FROM submissions WHERE task=? AND ("
            "(? AND status IN ('uploading','uploading_final')) OR "
            "(status='queued' AND (agent GLOB ? OR instr(agent,char(0))>0 OR split NOT IN ('validation','test') "
            "OR kind NOT IN ('agent','baseline'))) OR "
            "(status='done' AND CASE WHEN json_valid(result) "
            "THEN json_type(result)<>'object' ELSE 1 END)) LIMIT 1",
            (e.TASK, arrivals is None, enable_once.PREFIX + "*"),
        ).fetchone()
    )


def _launch_identity(db, *, allow_live):
    """Only removal may be pending at preparation. Never infer retirement from a clock."""
    from . import enable_lanes, enable_once

    launch = db.execute("SELECT value FROM settings WHERE key=?", (enable_once.LAUNCH,)).fetchone()
    if launch:
        old = enable_lanes._loads(launch[0])
        _require(
            type(old) is dict
            and type(old.get("at")) in (int, float)
            and 0 < old["at"] < float("inf")
            and not {"state", "error", "cleanup_retry_after"}.intersection(old)
        )
        if not allow_live or "removed" in old:
            removed = old.pop("removed", None)
            _require(type(removed) in (int, float) and old["at"] <= removed < float("inf"))
        return json.dumps(old, sort_keys=True)


def _retired_launch(db):
    """A pending or ambiguous legacy launch rules out a pool handoff."""
    _launch_identity(db, allow_live=False)


def _release_state(db, ticket, target):
    _require(_valid_ticket(ticket))
    fingerprint = drained(db, ticket)
    record = json.loads(
        db.execute("SELECT value FROM settings WHERE key=?", (CUT + ticket,)).fetchone()[0]
    )
    if target is not None:
        fingerprint = _pool_proof(db, ticket, record, fingerprint, target)
    else:
        _require("pool_origin" not in record)
        if e.NODE in record["nodes"]:
            _require(not _pool_history(db))
    return fingerprint, record


def enable_pool_fingerprint(store, ticket, config):
    """Return the drained-state and exact candidate commitment, without authorizing it."""
    target = enable_pool_config.canonical(config)
    with store.tx() as db:
        return _release_state(db, ticket, target)[0]


def release_enable_pool(store, ticket, config, *, verify_retirement_and_readiness,
                        still_authorized=None):
    """Install a reviewed one- or five-lane generation, never revert to legacy.

    The trusted operator supplies verify(ticket, fingerprint, config_copy).
    Only the exact snapshot it inspected can be committed; no default verifier.
    """
    target = enable_pool_config.canonical(config)

    def verify(cut, fingerprint):
        snapshot = json.loads(target)
        _require(verify_retirement_and_readiness(cut, fingerprint, snapshot) is True)
        _require(enable_pool_config.canonical(snapshot) == target)
        return enable_pool_config.canonical(config) == target

    renewed = "parent_sha256" in json.loads(target)
    _require(not renewed or callable(still_authorized))
    _release(store, ticket, verify, target, still_authorized=still_authorized)


def release(store, ticket, *, verify_retirement_and_readiness):
    """Require a trusted local verifier; this module supplies none.

    Bind its decision to this cut and the drained result fingerprint. Verification
    must not contact a cloud service while holding a Hub database lock.
    """
    _release(store, ticket, verify_retirement_and_readiness, None)


def _release(store, ticket, verify, target, *, still_authorized=None):
    with store.tx() as db:
        fingerprint, record = _release_state(db, ticket, target)
        if target is not None:
            supervised = _handoff_state(db, ticket, record, target)
            waiting = _queued(db, record["tasks"])
    _require(verify(ticket, fingerprint) is True)
    with contextlib.ExitStack() as locks:
        for node in record["nodes"]:
            if target is not None:
                locks.enter_context(placement_lock(store, node))
            locks.enter_context(_request_lock(store, node, exclusive=True))
        db = locks.enter_context(store.tx())
        if still_authorized is not None:
            _require(still_authorized() is True)
        _require(_release_state(db, ticket, target)[0] == fingerprint)
        if target is not None:
            _require(_handoff_state(db, ticket, record, target, installing=True) == supervised)
            # Include jobs submitted since preparation. The operator need not
            # freeze clients merely to prove no waiting row was lost or rebound.
            _require(waiting.issubset(_queued(db, record["tasks"])))
            from . import enable_lanes
            previous = enable_lanes._config(db)
            # Only the initial deferred cut can carry verified transfers.
            # Retain the exact journal across the in-transaction writes, not
            # merely a flag saying a prior snapshot allowed a pending upload.
            incoming = _arrivals(db, ticket, record)
            _require(previous is None or incoming is None)
            parked = _queued(db, record["tasks"])
            original = _binding(db, record["tasks"], record["nodes"], next_ticket=ticket)
            completed = _done(db, record["tasks"], set())
            heartbeat = db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone()
            settled = _claims(db, record["tasks"], record["nodes"])
            snapshot = None
            if previous:
                entries = _retired_plans(db)
                hello = db.execute(
                    "SELECT lane,config_sha256,seen,accepting FROM enable_lane_hello ORDER BY lane"
                ).fetchall()
                polls = _settled_polls(db, previous["generation"])
                proof = enable_lanes.digest([previous, hello, polls])
                entries.append({"plan": previous, "hello": hello, "proof": proof})
                snapshot = json.dumps(entries, sort_keys=True, allow_nan=False)
        for node in record["nodes"]:
            _require(
                db.execute(
                    "INSERT OR REPLACE INTO settings VALUES (?,?)",
                    (GENERATION + node, json.dumps(ticket)),
                ).rowcount
                == 1
            )
        if target is not None:
            if previous:
                # Preserve idle generations, including those with no claims.
                # Move HELLOs only under the exclusive release locks and
                # only after the retirement proof has been rechecked.
                _require(db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)",
                                    (enable_pool_config.HISTORY, snapshot)).rowcount == 1)
                _require(db.execute("DELETE FROM enable_lane_hello").rowcount == len(hello))
            _require(
                db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (POOL, target)).rowcount
                == 1
            )
        for key in _keys(record["tasks"], record["nodes"]) + [CUT + ticket]:
            _require(db.execute("DELETE FROM settings WHERE key=?", (key,)).rowcount == 1)
        if target is not None:
            plan = json.loads(target)
            if "parent_sha256" in plan:
                start, queue = int(time.time()), sorted(parked)
                window = dict(start=start, queue=queue, pins=_window_pins(db, plan, start, queue))
                _require(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                                    (WINDOW + ticket, json.dumps(window))).rowcount == 1)
            _require(
                dict(
                    db.execute(
                        "SELECT key,value FROM settings WHERE key IN (?,?)",
                        (POOL, GENERATION + e.NODE),
                    )
                )
                == {POOL: target, GENERATION + e.NODE: json.dumps(ticket)}
            )
            _require(not db.execute("SELECT 1 FROM enable_lane_hello").fetchone())
            _require(db.execute("SELECT value FROM settings WHERE key=?",
                                (enable_pool_config.HISTORY,)).fetchone()
                     == ((snapshot,) if previous else None))
            _require(_queued(db, record["tasks"]) == parked)
            _require(_claims(db, record["tasks"], record["nodes"]) == settled)
            _require(_done(db, record["tasks"], set()) == completed)
            _require(_binding(db, record["tasks"], record["nodes"]) == original)
            _require(db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone() == heartbeat)
            for key in _keys(record["tasks"], record["nodes"]) + [CUT + ticket]:
                _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone())
            _scope(db, record["tasks"], record["nodes"])
            _require(_arrivals(db, ticket, record) == incoming)
            _pool_obligations(db, arrivals=incoming)
            _require(enable_lanes.reconciled(db) is True)
            if "parent_sha256" in plan:
                _require(not db.execute("SELECT 1 FROM settings WHERE key=?",
                                        (RENEWAL + ticket,)).fetchone())
                _require(_window(db, plan) == window)
                _require(_window_pins(db, plan, start, queue) == window["pins"])
            if still_authorized is not None:
                _require(still_authorized() is True)
            _require(_handoff_state(db, ticket, record, target, installing=True) == supervised)
