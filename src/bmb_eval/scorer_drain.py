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

from . import enable_shared as e

TASK = "scoring_cut:task:"
NODE = "scoring_cut:node:"
CUT = "scoring_cut:id:"
GENERATION = "scoring_cut:generation:"
HEADER = "X-BMB-Scorer-Generation"

# A generation identifies a release, not a specific dispatch. Once Enable has
# switched, neither an empty inventory nor a stale heartbeat proves the first
# worker stopped. Preserve the assignment for its original result, or explicit
# reconciliation. SQL literals below come only from fixed module constants.
_SWITCHED = f"EXISTS (SELECT 1 FROM settings WHERE key='{GENERATION}{e.NODE}')"
# Both ordinary and filtered/sibling claims use this predicate in their
# assignment transaction. Recovery must not reissue held work either.
CAN_CLAIM = f"""NOT EXISTS (SELECT 1 FROM settings g
    WHERE g.key IN ('scoring_cut:task:' || s.task, 'scoring_cut:node:' || t.node_id))
    AND (s.task <> '{e.TASK}' OR NOT {_SWITCHED} OR
         (t.node_id = '{e.NODE}' AND s.node_id IS NULL AND s.assigned IS NULL))"""
CAN_RECOVER = f"""NOT EXISTS (SELECT 1 FROM settings g
    WHERE g.key IN ('scoring_cut:task:' || submissions.task,
                    'scoring_cut:node:' || submissions.node_id))
    AND NOT (submissions.task = '{e.TASK}' AND {_SWITCHED})"""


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
                expected = generation(store, node)
                supplied = handler.headers.get_all(HEADER, [])
                if supplied != ([] if expected is None else [expected]):
                    return handler._err(409, "stale_generation", "Check the worker generation.")
                if claim and node == e.NODE and expected is not None:
                    # A late poll must not issue work between the operator's
                    # last placement check and launch. Results stay available.
                    with placement_lock(store, node, poll=True) as ready:
                        if not ready:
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
    if is_held(store, node):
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

        _require(edges == [(e.TASK, e.NODE)])
        _require(
            not db.execute("SELECT 1 FROM settings WHERE key=?", (enable_once.LEASE,)).fetchone()
        )
    return [list(row) for row in edges]


def _claims(db, tasks, nodes):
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
            ticket = secrets.token_hex(16)
            for key in _keys(tasks, nodes):
                _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone())
                db.execute("INSERT INTO settings VALUES (?,?)", (key, json.dumps(ticket)))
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
            db.execute("INSERT INTO settings VALUES (?,?)", (CUT + ticket, json.dumps(record)))
    return ticket


def _digest(row):
    return hashlib.sha256(json.dumps(row, separators=(",", ":")).encode()).hexdigest()


def _binding(db, tasks, nodes):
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
            snapshot.append(_digest([name, row]))
            if row and name.startswith("sealed_launch:"):
                launch = json.loads(row[0])
                _require(
                    launch.get("state") != "launching" and not launch.get("cleanup_retry_after")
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
        _require(ident[4] == 1 and not blocked.get("tasks") and not blocked.get("why"))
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
    active, parked = _claims(db, tasks, nodes)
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


def record_result(db, sid, node, body):
    """While draining, only finish the original owner's claim or ACK the identical receipt."""
    row = db.execute(
        "SELECT task,node_id,status,result,assigned,manifest_id,split FROM submissions WHERE id=?",
        (sid,),
    ).fetchone()
    if not row:
        return False
    task, owner, status, result, stamp, mid, split = row
    if task == e.TASK:
        if status not in ("assigned", "queued", "done"):
            return False
        switched = db.execute(
            "SELECT 1 FROM settings WHERE key=?", (GENERATION + e.NODE,)
        ).fetchone()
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


def release(store, ticket, *, verify_retirement_and_readiness):
    """Require a trusted local verifier; this module supplies none.

    Bind its decision to this cut and the drained result fingerprint. Verification
    must not contact a cloud service while holding a Hub database lock.
    """
    with store.tx() as db:
        fingerprint = drained(db, ticket)
        nodes = json.loads(
            db.execute("SELECT value FROM settings WHERE key=?", (CUT + ticket,)).fetchone()[0]
        )["nodes"]
    _require(verify_retirement_and_readiness(ticket, fingerprint) is True)
    with contextlib.ExitStack() as locks:
        for node in nodes:
            locks.enter_context(_request_lock(store, node, exclusive=True))
        db = locks.enter_context(store.tx())
        _require(drained(db, ticket) == fingerprint)
        for node in nodes:
            db.execute(
                "INSERT OR REPLACE INTO settings VALUES (?,?)",
                (GENERATION + node, json.dumps(ticket)),
            )
        record = json.loads(
            db.execute("SELECT value FROM settings WHERE key=?", (CUT + ticket,)).fetchone()[0]
        )
        for key in _keys(record["tasks"], record["nodes"]) + [CUT + ticket]:
            _require(db.execute("DELETE FROM settings WHERE key=?", (key,)).rowcount == 1)
